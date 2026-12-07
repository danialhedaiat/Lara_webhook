"""Bulk-write stock and prices straight into the WooCommerce tables with SQLAlchemy.

Mirrors what WooCommerce itself keeps in step when a product's stock or price
changes:

* ``wp_postmeta``: ``_stock``, ``_stock_status``, ``_regular_price``, ``_sale_price``,
  ``_price`` (active price) and, when sale prices are synced, the sale date range.
* ``wp_wc_product_meta_lookup``: ``stock_quantity``, ``stock_status``, ``min_price``,
  ``max_price``, ``onsale`` (used by shop filters and sorting).
* the ``outofstock`` term of ``product_visibility`` (used to hide sold-out products).
* variable-product parents: ``_price``, ``_stock_status``, their lookup row and
  visibility term are recomputed from the variations, and the
  ``wc_var_prices`` transients are deleted.
* caches that would keep showing the old price or stock (``clear_caches``): the Boom
  theme's rendered product boxes (``_transient_boom_*``), WooCommerce's on-sale list
  (``wc_products_onsale``) and the product query-cache versions. WooCommerce does this
  itself when a product is saved; direct writes skip those hooks.

Updates use one ``UPDATE ... CASE`` per column per chunk, and each chunk is one
transaction: a failure rolls the whole chunk back.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from sqlalchemy import case, delete, func, insert, or_, select, update
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.wordpress import (
    WooCommerceProductLookup,
    WordPressOption,
    WordPressPost,
    WordPressPostMeta,
    WordPressTerm,
    WordPressTermRelationship,
    WordPressTermTaxonomy,
)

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
    for change in updates:
        product = change.product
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
        state[change.field] = change.new
        state["stock_changed" if change.field == "stock_quantity" else "price_changed"] = True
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


# --- writes, all through the models in app/models/wordpress.py ------------------------


def case_update(session: Session, key: Any, column: Any, values: dict[int, Any], *where: Any) -> None:
    """One ``UPDATE ... SET column = CASE key WHEN id THEN value ... END WHERE key IN (...)``."""
    if not values:
        return
    statement = (
        update(column.class_)
        .where(key.in_(list(values)), *where)
        .values({column.key: case(values, value=key, else_=column)})
        .execution_options(synchronize_session=False)
    )
    session.execute(statement)


def write_meta(session: Session, meta: dict[int, dict[str, str]]) -> None:
    """Set postmeta values: CASE-update existing rows (every duplicate), insert missing ones."""
    by_key: dict[str, dict[int, str]] = {}
    for post_id, values in meta.items():
        for meta_key, value in values.items():
            by_key.setdefault(meta_key, {})[post_id] = value
    for meta_key, values in by_key.items():
        existing = set(
            session.scalars(
                select(WordPressPostMeta.post_id)
                .where(WordPressPostMeta.meta_key == meta_key, WordPressPostMeta.post_id.in_(list(values)))
                .distinct()
            )
        )
        case_update(
            session,
            WordPressPostMeta.post_id,
            WordPressPostMeta.meta_value,
            {i: v for i, v in values.items() if i in existing},
            WordPressPostMeta.meta_key == meta_key,
        )
        missing = [
            {"post_id": i, "meta_key": meta_key, "meta_value": v} for i, v in values.items() if i not in existing
        ]
        if missing:
            session.execute(insert(WordPressPostMeta), missing)


def write_lookup(session: Session, rows: dict[int, dict[str, Any]]) -> None:
    by_column: dict[str, dict[int, Any]] = {}
    for product_id, values in rows.items():
        for column, value in values.items():
            by_column.setdefault(column, {})[product_id] = value
    for column, values in by_column.items():
        case_update(
            session,
            WooCommerceProductLookup.product_id,
            getattr(WooCommerceProductLookup, column),
            values,
        )


def outofstock_term(session: Session) -> int | None:
    return session.scalar(
        select(WordPressTermTaxonomy.term_taxonomy_id)
        .join(WordPressTerm, WordPressTerm.term_id == WordPressTermTaxonomy.term_id)
        .where(WordPressTermTaxonomy.taxonomy == "product_visibility", WordPressTerm.slug == "outofstock")
    )


def write_visibility(session: Session, statuses: dict[int, str], term_id: int | None) -> None:
    """Products, variations and variable parents carry the ``outofstock`` term when sold out."""
    if term_id is None or not statuses:
        return
    out = [i for i, s in statuses.items() if s == "outofstock"]
    back = [i for i, s in statuses.items() if s != "outofstock"]
    if out:
        session.execute(
            insert(WordPressTermRelationship)
            .prefix_with("IGNORE", dialect="mysql")
            .prefix_with("OR IGNORE", dialect="sqlite"),
            [{"object_id": i, "term_taxonomy_id": term_id, "term_order": 0} for i in out],
        )
    if back:
        session.execute(
            delete(WordPressTermRelationship)
            .where(
                WordPressTermRelationship.term_taxonomy_id == term_id,
                WordPressTermRelationship.object_id.in_(back),
            )
            .execution_options(synchronize_session=False)
        )
    # Same rule as WordPress' _update_post_term_count: published objects only.
    published = (
        select(func.count())
        .select_from(WordPressTermRelationship)
        .join(WordPressPost, WordPressPost.id == WordPressTermRelationship.object_id)
        .where(WordPressTermRelationship.term_taxonomy_id == term_id, WordPressPost.post_status == "publish")
        .scalar_subquery()
    )
    session.execute(
        update(WordPressTermTaxonomy)
        .where(WordPressTermTaxonomy.term_taxonomy_id == term_id)
        .values(count=published)
        .execution_options(synchronize_session=False)
    )


def _parent_aggregates(session: Session, parent_ids: set[int]):
    lookup = WooCommerceProductLookup
    return session.execute(
        select(
            WordPressPost.post_parent,
            func.min(func.nullif(lookup.min_price, 0)).label("min_price"),
            func.max(func.nullif(lookup.max_price, 0)).label("max_price"),
            func.max(case((lookup.onsale == 1, 1), else_=0)).label("onsale"),
            func.max(case((lookup.stock_status == "instock", 1), else_=0)).label("instock"),
            func.max(case((lookup.stock_status == "onbackorder", 1), else_=0)).label("onbackorder"),
        )
        .join(lookup, lookup.product_id == WordPressPost.id)
        .where(
            WordPressPost.post_type == "product_variation",
            WordPressPost.post_status.in_(("publish", "private")),
            WordPressPost.post_parent.in_(sorted(parent_ids)),
        )
        .group_by(WordPressPost.post_parent)
    )


def sync_parents(session: Session, parent_ids: set[int], term_id: int | None) -> None:
    if not parent_ids:
        return
    meta: dict[int, dict[str, str]] = {}
    lookup: dict[int, dict[str, Any]] = {}
    statuses: dict[int, str] = {}
    for row in _parent_aggregates(session, parent_ids):
        parent = int(row.post_parent)
        status = "instock" if row.instock else ("onbackorder" if row.onbackorder else "outofstock")
        meta[parent] = {"_price": number(row.min_price), "_stock_status": status}
        lookup[parent] = {
            "min_price": row.min_price,
            "max_price": row.max_price,
            "onsale": 1 if row.onsale else 0,
            "stock_status": status,
        }
        statuses[parent] = status
    write_meta(session, meta)
    write_lookup(session, lookup)
    write_visibility(session, statuses, term_id)
    names = [
        f"{prefix}{parent}"
        for parent in parent_ids
        for prefix in ("_transient_wc_var_prices_", "_transient_timeout_wc_var_prices_")
    ]
    session.execute(
        delete(WordPressOption)
        .where(WordPressOption.option_name.in_(names))
        .execution_options(synchronize_session=False)
    )


CACHE_PREFIXES = ("_transient_boom_", "_transient_timeout_boom_")
CACHE_OPTIONS = ("_transient_wc_products_onsale", "_transient_timeout_wc_products_onsale")
TRANSIENT_VERSIONS = ("_transient_product-transient-version", "_transient_product_query-transient-version")


def clear_caches(session: Session) -> int:
    """Drop cached product HTML/lists and bump WooCommerce's product cache versions.

    Returns the number of deleted cache rows. Everything removed is rebuilt on the next
    page view.
    """
    name = WordPressOption.option_name
    deleted = session.execute(
        delete(WordPressOption)
        .where(or_(name.in_(CACHE_OPTIONS), *(name.startswith(p, autoescape=True) for p in CACHE_PREFIXES)))
        .execution_options(synchronize_session=False)
    ).rowcount
    # Same as WC_Cache_Helper::get_transient_version(..., true): a new version makes every
    # cached product query stale.
    session.execute(
        update(WordPressOption)
        .where(name.in_(TRANSIENT_VERSIONS))
        .values(option_value=str(int(time.time())))
        .execution_options(synchronize_session=False)
    )
    return deleted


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
            write_visibility(session, {s.id: s.stock_status for s in chunk if s.stock_changed}, term_id)
            sync_parents(session, {s.parent_id for s in chunk if s.post_type == "product_variation"}, term_id)
            session.commit()
            written += len(chunk)
        except Exception as exc:  # noqa: BLE001 - report the chunk and continue with the next
            session.rollback()
            errors.append(f"products {chunk[0].id}..{chunk[-1].id}: {exc}")
    if written:
        try:
            clear_caches(session)
            session.commit()
        except Exception as exc:  # noqa: BLE001 - the data is written; only the caches are stale
            session.rollback()
            errors.append(f"clearing caches: {exc}")
    return written, errors
