"""Bulk-write stock and prices straight into the WooCommerce tables with SQLAlchemy.

Mirrors what WooCommerce itself keeps in step when a product's stock or price
changes (and what the previous Laravel ``WooCommerceDirectDbService`` wrote):

* ``wp_postmeta``: ``_stock``, ``_stock_status``, ``_regular_price``, ``_sale_price``,
  ``_price`` (active price) and, when sale prices are synced, the sale date range.
* ``wp_wc_product_meta_lookup``: ``stock_quantity``, ``stock_status``, ``min_price``,
  ``max_price``, ``onsale`` (used by shop filters and sorting).
* the ``outofstock`` term of ``product_visibility`` (used to hide sold-out products).
* variable-product parents: ``_price``, ``_stock_status``, their lookup row and
  visibility term are recomputed from the variations, and the
  ``wc_var_prices`` transients are deleted.

Updates use one ``UPDATE ... CASE`` per column per chunk, and each chunk is one
transaction: a failure rolls the whole chunk back.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.orm import Session

from app.core.config import settings

CHUNK_SIZE = 500


@dataclass(frozen=True)
class ProductState:
    """The full target state of one product/variation after applying its updates."""

    id: int
    parent_id: int
    post_type: str
    backorders: str
    stock: int | None
    regular_price: Decimal | None
    sale_price: Decimal | None
    stock_changed: bool
    price_changed: bool

    @property
    def on_sale(self) -> bool:
        return bool(self.sale_price and self.regular_price and self.sale_price < self.regular_price)

    @property
    def active_price(self) -> Decimal | None:
        return self.sale_price if self.on_sale else self.regular_price

    @property
    def stock_status(self) -> str:
        if self.stock is not None and self.stock > 0:
            return "instock"
        return "onbackorder" if self.backorders in ("yes", "notify") else "outofstock"


def number(value: Decimal | int | None) -> str:
    """WooCommerce stores prices and stock as plain numeric strings ("" when unset)."""
    if value is None:
        return ""
    value = Decimal(value)
    return str(value.quantize(Decimal(1))) if value == value.to_integral_value() else str(value.normalize())


def target_states(updates: Iterable[Any]) -> list[ProductState]:
    """Fold ``stock_sync.Update`` objects into one target state per product."""
    by_id: dict[int, dict[str, Any]] = {}
    for update in updates:
        product = update.product
        state = by_id.setdefault(
            product.id,
            {
                "product": product,
                "stock_quantity": product.stock,
                "regular_price": product.regular_price,
                "sale_price": product.sale_price,
                "stock_changed": False,
                "price_changed": False,
            },
        )
        state[update.field] = update.new
        state["stock_changed" if update.field == "stock_quantity" else "price_changed"] = True
    return [
        ProductState(
            id=s["product"].id,
            parent_id=s["product"].parent_id,
            post_type=s["product"].post_type,
            backorders=s["product"].backorders,
            stock=s["stock_quantity"],
            regular_price=s["regular_price"],
            sale_price=s["sale_price"],
            stock_changed=s["stock_changed"],
            price_changed=s["price_changed"],
        )
        for s in by_id.values()
    ]


def meta_values(state: ProductState) -> dict[str, str]:
    values: dict[str, str] = {}
    if state.stock_changed:
        values["_stock"] = number(state.stock)
        values["_stock_status"] = state.stock_status
    if state.price_changed:
        values["_regular_price"] = number(state.regular_price)
        values["_sale_price"] = number(state.sale_price) if state.on_sale else ""
        values["_price"] = number(state.active_price)
        if settings.sync_sale_prices:
            # Rahkaran's discount has no schedule; a stale WooCommerce range would hide it.
            values["_sale_price_dates_from"] = ""
            values["_sale_price_dates_to"] = ""
    return values


def lookup_values(state: ProductState) -> dict[str, Any]:
    values: dict[str, Any] = {}
    if state.stock_changed:
        values["stock_quantity"] = state.stock
        values["stock_status"] = state.stock_status
    if state.price_changed:
        values["min_price"] = state.active_price
        values["max_price"] = state.active_price
        values["onsale"] = 1 if state.on_sale else 0
    return values


# --- SQL helpers -------------------------------------------------------------------


def case_update(
    session: Session, table: str, key: str, column: str, values: dict[int, Any], where: str = "", params: dict | None = None
) -> None:
    """``UPDATE table SET column = CASE key WHEN id THEN value ... END WHERE key IN (...)``."""
    if not values:
        return
    binds: dict[str, Any] = dict(params or {})
    whens = []
    for index, (row_id, value) in enumerate(values.items()):
        binds[f"i{index}"] = row_id
        binds[f"v{index}"] = value
        whens.append(f"WHEN :i{index} THEN :v{index}")
    binds["ids"] = list(values)
    statement = text(
        f"UPDATE {table} SET {column} = CASE {key} {' '.join(whens)} ELSE {column} END "
        f"WHERE {key} IN :ids {where}"
    ).bindparams(bindparam("ids", expanding=True))
    session.execute(statement, binds)


def write_meta(session: Session, meta: dict[int, dict[str, str]]) -> None:
    """Set postmeta values: CASE-update existing rows (all duplicates), insert missing ones."""
    by_key: dict[str, dict[int, str]] = {}
    for post_id, values in meta.items():
        for key, value in values.items():
            by_key.setdefault(key, {})[post_id] = value
    for key, values in by_key.items():
        existing = {
            int(r[0])
            for r in session.execute(
                text("SELECT DISTINCT post_id FROM wp_postmeta WHERE meta_key = :k AND post_id IN :ids").bindparams(
                    bindparam("ids", expanding=True)
                ),
                {"k": key, "ids": list(values)},
            )
        }
        case_update(
            session, "wp_postmeta", "post_id", "meta_value",
            {i: v for i, v in values.items() if i in existing},
            where="AND meta_key = :k", params={"k": key},
        )
        missing = [{"p": i, "k": key, "v": v} for i, v in values.items() if i not in existing]
        if missing:
            session.execute(
                text("INSERT INTO wp_postmeta (post_id, meta_key, meta_value) VALUES (:p, :k, :v)"), missing
            )


def write_lookup(session: Session, rows: dict[int, dict[str, Any]]) -> None:
    by_column: dict[str, dict[int, Any]] = {}
    for product_id, values in rows.items():
        for column, value in values.items():
            by_column.setdefault(column, {})[product_id] = value
    for column, values in by_column.items():
        case_update(session, "wp_wc_product_meta_lookup", "product_id", column, values)


def outofstock_term(session: Session) -> int | None:
    row = session.execute(
        text(
            "SELECT tt.term_taxonomy_id FROM wp_terms t "
            "JOIN wp_term_taxonomy tt ON tt.term_id = t.term_id "
            "WHERE tt.taxonomy = 'product_visibility' AND t.slug = 'outofstock'"
        )
    ).first()
    return int(row[0]) if row else None


def write_visibility(session: Session, statuses: dict[int, str], term_id: int | None) -> None:
    """Products, variations and variable parents carry the ``outofstock`` term when sold out."""
    if term_id is None or not statuses:
        return
    out = [i for i, s in statuses.items() if s == "outofstock"]
    back = [i for i, s in statuses.items() if s != "outofstock"]
    if out:
        session.execute(
            text(
                "INSERT IGNORE INTO wp_term_relationships (object_id, term_taxonomy_id, term_order) "
                "VALUES (:o, :t, 0)"
            ),
            [{"o": i, "t": term_id} for i in out],
        )
    if back:
        session.execute(
            text("DELETE FROM wp_term_relationships WHERE term_taxonomy_id = :t AND object_id IN :ids").bindparams(
                bindparam("ids", expanding=True)
            ),
            {"t": term_id, "ids": back},
        )
    session.execute(
        text(
            # Same rule as WordPress' _update_post_term_count: published objects only.
            "UPDATE wp_term_taxonomy SET count = "
            "(SELECT COUNT(*) FROM wp_term_relationships r JOIN wp_posts p ON p.ID = r.object_id "
            "WHERE r.term_taxonomy_id = :t AND p.post_status = 'publish') "
            "WHERE term_taxonomy_id = :t"
        ),
        {"t": term_id},
    )


PARENT_AGGREGATES_SQL = text(
    """
    SELECT v.post_parent,
           MIN(NULLIF(l.min_price, 0)) AS min_price,
           MAX(NULLIF(l.max_price, 0)) AS max_price,
           MAX(l.onsale = 1) AS onsale,
           MAX(l.stock_status = 'instock') AS instock,
           MAX(l.stock_status = 'onbackorder') AS onbackorder
    FROM wp_posts v
    JOIN wp_wc_product_meta_lookup l ON l.product_id = v.ID
    WHERE v.post_type = 'product_variation' AND v.post_status IN ('publish', 'private')
      AND v.post_parent IN :ids
    GROUP BY v.post_parent
    """
).bindparams(bindparam("ids", expanding=True))


def sync_parents(session: Session, parent_ids: set[int], term_id: int | None) -> None:
    if not parent_ids:
        return
    meta: dict[int, dict[str, str]] = {}
    lookup: dict[int, dict[str, Any]] = {}
    statuses: dict[int, str] = {}
    for row in session.execute(PARENT_AGGREGATES_SQL, {"ids": sorted(parent_ids)}).mappings():
        parent = int(row["post_parent"])
        status = "instock" if row["instock"] else ("onbackorder" if row["onbackorder"] else "outofstock")
        meta[parent] = {"_price": number(row["min_price"]), "_stock_status": status}
        lookup[parent] = {
            "min_price": row["min_price"],
            "max_price": row["max_price"],
            "onsale": 1 if row["onsale"] else 0,
            "stock_status": status,
        }
        statuses[parent] = status
    write_meta(session, meta)
    write_lookup(session, lookup)
    write_visibility(session, statuses, term_id)
    names = [f"{prefix}{parent}" for parent in parent_ids
             for prefix in ("_transient_wc_var_prices_", "_transient_timeout_wc_var_prices_")]
    session.execute(
        text("DELETE FROM wp_options WHERE option_name IN :names").bindparams(bindparam("names", expanding=True)),
        {"names": names},
    )


# --- entry point -------------------------------------------------------------------


def apply_updates(session: Session, updates: list[Any]) -> tuple[int, list[str]]:
    """Write ``stock_sync.Update`` objects; returns (products written, error messages)."""
    states = target_states(updates)
    term_id = outofstock_term(session)
    session.commit()  # end the read transaction; each chunk below is its own transaction
    written = 0
    errors: list[str] = []
    for start in range(0, len(states), CHUNK_SIZE):
        chunk = states[start : start + CHUNK_SIZE]
        try:
            write_meta(session, {s.id: meta_values(s) for s in chunk})
            write_lookup(session, {s.id: lookup_values(s) for s in chunk})
            write_visibility(
                session,
                {s.id: s.stock_status for s in chunk if s.stock_changed},
                term_id,
            )
            sync_parents(session, {s.parent_id for s in chunk if s.post_type == "product_variation"}, term_id)
            session.commit()
            written += len(chunk)
        except Exception as exc:  # noqa: BLE001 - report the chunk and continue with the next
            session.rollback()
            errors.append(f"products {chunk[0].id}..{chunk[-1].id}: {exc}")
    return written, errors
