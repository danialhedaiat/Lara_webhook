"""Rahkaran -> WooCommerce stock and price sync.

Two jobs, both driven by Celery beat (``app/tasks/sync.py``):

* catalog: reads every Rahkaran retail product (barcode -> productId, fee), stores
  the map in ``SYNC_STATE_DIR`` and, when ``SYNC_PRICES`` is on, updates WooCommerce
  regular prices that differ.
* stock: for each published WooCommerce product/variation with a SKU and managed
  stock, asks Rahkaran for the remaining quantity in ``RAHKARAN_INVENTORY_ID`` and
  updates the ones that differ.

The site SKU is the Rahkaran barcode (``productNumber``). Rahkaran fees are pre-VAT
rial; site prices are VAT-inclusive toman: ``fee * (1 + VAT) / RAHKARAN_AMOUNT_MULTIPLIER``,
where VAT (9% or 10%) is the rate that gives a round price (see ``site_price``).

Reads come from the WordPress database; writes go through the WooCommerce REST API so
WooCommerce updates stock status, lookup tables and caches itself. Nothing is written
unless ``SYNC_APPLY`` is true (or ``--apply`` on the command line).
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import queue
import time
from collections import defaultdict
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.config import settings
from app.services.rahkaran import RahkaranClient, RahkaranError

try:  # Linux containers; the lock is a no-op where fcntl is missing (Windows dev).
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

CATALOG_FILE = "rahkaran_catalog.json"
WC_BATCH_SIZE = 100
SAMPLE_SIZE = 20


@dataclass(frozen=True)
class SiteProduct:
    id: int
    parent_id: int
    post_type: str  # "product" or "product_variation"
    sku: str
    manage_stock: bool
    stock: int | None
    regular_price: Decimal | None
    sale_price: Decimal | None


@dataclass(frozen=True)
class CatalogEntry:
    product_id: int
    fee: Decimal


@dataclass(frozen=True)
class Update:
    product: SiteProduct
    field: str  # "stock_quantity" or "regular_price"
    old: Any
    new: Any


# --- pure helpers -----------------------------------------------------------


def to_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        result = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    return result if result.is_finite() else None


def vat_rates() -> list[Decimal]:
    return [Decimal(x) for x in settings.sync_vat_rates.replace(" ", "").split(",") if x]


def site_price(fee: Decimal, current: Decimal | None = None) -> Decimal | None:
    """Pre-VAT rial fee -> VAT-inclusive toman, or None when no VAT rate gives a round price.

    Rahkaran adds 9% or 10% VAT per product and the result is a round number, but the
    API does not say which rate applies. For each rounding step in
    ``SYNC_PRICE_ROUND_RIAL`` (coarsest first), each rate in ``SYNC_VAT_RATES`` is tried;
    a candidate counts when ``fee * (1 + rate)`` is within
    ``SYNC_PRICE_ROUND_TOLERANCE_RIAL`` of a multiple of the step. If several count, the
    one equal to the current site price wins, otherwise the closest (ties: the first
    rate listed). If no step gives a candidate, a current price that equals either rate
    to the whole toman is kept as it is.
    """
    multiplier = settings.rahkaran_amount_multiplier
    tolerance = settings.sync_price_round_tolerance_rial
    rates = vat_rates()
    for unit in price_round_units():
        candidates: list[tuple[Decimal, Decimal]] = []  # (deviation, toman price)
        for rate in rates:
            gross = fee * (Decimal(1) + rate)
            rounded = (gross / unit).quantize(Decimal(1), rounding=ROUND_HALF_UP) * unit
            if rounded > 0 and abs(gross - rounded) <= tolerance:
                candidates.append((abs(gross - rounded), rounded / multiplier))
        if candidates:
            for _, price in candidates:
                if current is not None and price == current:
                    return price
            return min(candidates, key=lambda c: c[0])[1]
    if current is not None:
        for rate in rates:
            exact = (fee * (Decimal(1) + rate) / multiplier).quantize(Decimal(1), rounding=ROUND_HALF_UP)
            if exact == current:
                return current
    return None


def price_round_units() -> list[Decimal]:
    return [Decimal(x) for x in settings.sync_price_round_rial.replace(" ", "").split(",") if x]


def store_quantity(rows: Iterable[dict[str, Any]], store_ids: Iterable[int]) -> int:
    """Whole units available across ``store_ids``; null/negative per store count as 0."""
    wanted = set(store_ids)
    total = Decimal(0)
    for row in rows:
        try:
            row_store = int(row.get("StoreID"))
        except (TypeError, ValueError):
            continue
        if row_store in wanted:
            total += max(Decimal(0), to_decimal(row.get("RemainingQuantity")) or Decimal(0))
    return int(total)


def stock_store_ids() -> list[int]:
    """``SYNC_STOCK_STORE_IDS`` (comma-separated), else ``RAHKARAN_INVENTORY_ID``."""
    ids = [int(x) for x in settings.sync_stock_store_ids.replace(" ", "").split(",") if x]
    return ids or [settings.rahkaran_inventory_id]


def drop_variable_parents(products: Iterable[SiteProduct], parent_ids: set[int]) -> list[SiteProduct]:
    """Variable-product parents can carry a SKU, but stock and price live on the variations."""
    return [p for p in products if not (p.post_type == "product" and p.id in parent_ids)]


def diff_stock(products: Iterable[SiteProduct], quantities: dict[str, int]) -> list[Update]:
    """``quantities`` maps SKU -> Rahkaran quantity; SKUs missing from it are left alone."""
    updates = []
    for product in products:
        if not product.manage_stock or product.sku not in quantities:
            continue
        target = quantities[product.sku]
        if product.stock != target:
            updates.append(Update(product, "stock_quantity", product.stock, target))
    return updates


def diff_prices(
    products: Iterable[SiteProduct], catalog: dict[str, CatalogEntry]
) -> tuple[list[Update], list[Update], list[SiteProduct]]:
    """Return (updates, skipped_too_large, no_round_price)."""
    updates: list[Update] = []
    skipped: list[Update] = []
    unresolved: list[SiteProduct] = []
    for product in products:
        entry = catalog.get(product.sku)
        if entry is None or entry.fee <= 0:
            continue
        current = product.regular_price
        target = site_price(entry.fee, current)
        if target is None:
            unresolved.append(product)
            continue
        if current is not None and current == target:
            continue
        update = Update(product, "regular_price", current, target)
        if current and abs(target - current) / current > settings.sync_max_price_change_ratio:
            skipped.append(update)
        else:
            updates.append(update)
    return updates, skipped, unresolved


# --- site (WordPress DB) ------------------------------------------------------

SITE_PRODUCTS_SQL = text(
    """
    SELECT p.ID AS id, p.post_parent AS parent_id, p.post_type AS post_type,
           TRIM(sku.meta_value) AS sku, ms.meta_value AS manage_stock, st.meta_value AS stock,
           rp.meta_value AS regular_price, sp.meta_value AS sale_price
    FROM wp_posts p
    JOIN wp_postmeta sku ON sku.post_id = p.ID AND sku.meta_key = '_sku'
    LEFT JOIN wp_postmeta ms ON ms.post_id = p.ID AND ms.meta_key = '_manage_stock'
    LEFT JOIN wp_postmeta st ON st.post_id = p.ID AND st.meta_key = '_stock'
    LEFT JOIN wp_postmeta rp ON rp.post_id = p.ID AND rp.meta_key = '_regular_price'
    LEFT JOIN wp_postmeta sp ON sp.post_id = p.ID AND sp.meta_key = '_sale_price'
    WHERE p.post_type IN ('product', 'product_variation')
      AND p.post_status IN ('publish', 'private')
      AND TRIM(sku.meta_value) <> ''
    """
)

PARENTS_SQL = text(
    """
    SELECT DISTINCT post_parent FROM wp_posts
    WHERE post_type = 'product_variation' AND post_status IN ('publish', 'private')
    """
)


def load_site_products(session: Session) -> list[SiteProduct]:
    products = []
    for row in session.execute(SITE_PRODUCTS_SQL).mappings():
        stock = to_decimal(row["stock"])
        products.append(
            SiteProduct(
                id=int(row["id"]),
                parent_id=int(row["parent_id"]),
                post_type=row["post_type"],
                sku=str(row["sku"]),
                manage_stock=row["manage_stock"] == "yes",
                stock=int(stock) if stock is not None else None,
                regular_price=to_decimal(row["regular_price"]),
                sale_price=to_decimal(row["sale_price"]),
            )
        )
    parents = {int(r[0]) for r in session.execute(PARENTS_SQL)}
    return drop_variable_parents(products, parents)


# --- Rahkaran -------------------------------------------------------------------


def state_dir() -> Path:
    path = Path(settings.sync_state_dir)
    path.mkdir(parents=True, exist_ok=True)
    return path


def build_catalog(client: RahkaranPool) -> dict[str, CatalogEntry]:
    catalog: dict[str, CatalogEntry] = {}
    for item in client.iter_products(settings.sync_products_page_size):
        barcode = str(item.get("productNumber") or "").strip()
        fee = to_decimal(item.get("fee"))
        try:
            product_id = int(item.get("productId"))
        except (TypeError, ValueError):
            continue
        if barcode and fee is not None:
            catalog[barcode] = CatalogEntry(product_id, fee)
    return catalog


def save_catalog(catalog: dict[str, CatalogEntry]) -> None:
    path = state_dir() / CATALOG_FILE
    tmp = path.with_suffix(".tmp")
    data = {
        "built_at": time.time(),
        "products": {k: [v.product_id, str(v.fee)] for k, v in catalog.items()},
    }
    tmp.write_text(json.dumps(data), encoding="utf-8")
    os.replace(tmp, path)


def load_catalog() -> tuple[dict[str, CatalogEntry], float] | None:
    path = Path(settings.sync_state_dir) / CATALOG_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        catalog = {k: CatalogEntry(int(v[0]), Decimal(v[1])) for k, v in data["products"].items()}
        return catalog, float(data["built_at"])
    except (OSError, ValueError, KeyError, TypeError, InvalidOperation):
        return None


class RahkaranPool:
    """Several logged-in Rahkaran sessions shared by the sync threads.

    Rahkaran handles the requests of one session one at a time, so threads sharing a
    single session gain nothing; each thread borrows its own session from the pool.
    """

    def __init__(self, size: int, timeout: float = 30.0) -> None:
        self.clients = [RahkaranClient(timeout=timeout) for _ in range(max(1, size))]
        self._free: queue.Queue[RahkaranClient] = queue.Queue()

    def login(self) -> None:
        with ThreadPoolExecutor(max_workers=len(self.clients)) as pool:
            list(pool.map(lambda client: client.login(), self.clients))
        for client in self.clients:
            self._free.put(client)

    def close(self) -> None:
        for client in self.clients:
            client.close()

    def _call(self, method: str, *args: Any) -> Any:
        client = self._free.get()
        try:
            return getattr(client, method)(*args)
        finally:
            self._free.put(client)

    def iter_products(self, page_size: int) -> Iterator[dict[str, Any]]:
        return self.clients[0].iter_products(page_size)

    def get_product_by_barcode(self, barcode: str) -> dict[str, Any] | None:
        return self._call("get_product_by_barcode", barcode)

    def get_remaining_quantities(self, product_id: int) -> list[dict[str, Any]]:
        return self._call("get_remaining_quantities", product_id)


def _parallel(fn, items: list[Any]) -> Iterator[tuple[Any, Any, Exception | None]]:
    def call(item: Any) -> tuple[Any, Any, Exception | None]:
        try:
            return item, fn(item), None
        except (httpx.HTTPError, RahkaranError) as exc:
            return item, None, exc

    with ThreadPoolExecutor(max_workers=max(1, settings.sync_concurrency)) as pool:
        yield from pool.map(call, items)


def resolve_missing(
    client: RahkaranPool, catalog: dict[str, CatalogEntry], skus: Iterable[str]
) -> int:
    """Look up site SKUs absent from the catalog by barcode; returns how many were found."""
    missing = sorted({sku for sku in skus if sku not in catalog})
    found = 0
    for sku, product, error in _parallel(client.get_product_by_barcode, missing):
        if error is None and product:
            fee = to_decimal(product.get("fee"))
            catalog[sku] = CatalogEntry(int(product["productId"]), fee or Decimal(0))
            found += 1
    return found


def fetch_quantities(
    client: RahkaranPool, sku_to_product_id: dict[str, int]
) -> tuple[dict[str, int], list[str]]:
    """Return (sku -> quantity, failed skus). Failed SKUs must not be treated as 0."""
    store_ids = stock_store_ids()
    by_product: dict[int, list[str]] = defaultdict(list)
    for sku, product_id in sku_to_product_id.items():
        by_product[product_id].append(sku)
    quantities: dict[str, int] = {}
    failed: list[str] = []
    for product_id, rows, error in _parallel(client.get_remaining_quantities, list(by_product)):
        if error is not None:
            failed.extend(by_product[product_id])
            continue
        quantity = store_quantity(rows, store_ids)
        for sku in by_product[product_id]:
            quantities[sku] = quantity
    return quantities, failed


# --- WooCommerce writes ----------------------------------------------------------


class WooCommerceWriter:
    def __init__(self) -> None:
        if not settings.woocommerce_consumer_key or not settings.woocommerce_consumer_secret:
            raise RuntimeError(
                "SYNC_APPLY needs WOOCOMMERCE_CONSUMER_KEY and WOOCOMMERCE_CONSUMER_SECRET"
            )
        headers = {}
        if settings.woocommerce_forwarded_proto:
            headers["X-Forwarded-Proto"] = settings.woocommerce_forwarded_proto
        self.http = httpx.Client(
            base_url=settings.woocommerce_api_url.rstrip("/") + "/wp-json/wc/v3",
            auth=(settings.woocommerce_consumer_key, settings.woocommerce_consumer_secret),
            headers=headers,
            timeout=httpx.Timeout(120.0, connect=10.0),
            follow_redirects=False,
        )

    def close(self) -> None:
        self.http.close()

    def apply(self, updates: list[Update]) -> tuple[int, list[str]]:
        """Send updates in batches; returns (items accepted, error messages)."""
        groups: dict[str, dict[int, dict[str, Any]]] = defaultdict(dict)
        for update in updates:
            product = update.product
            endpoint = (
                f"/products/{product.parent_id}/variations/batch"
                if product.post_type == "product_variation"
                else "/products/batch"
            )
            item = groups[endpoint].setdefault(product.id, {"id": product.id})
            item[update.field] = (
                str(update.new) if update.field == "regular_price" else int(update.new)
            )
        accepted = 0
        errors: list[str] = []
        for endpoint, items in groups.items():
            payload = list(items.values())
            for start in range(0, len(payload), WC_BATCH_SIZE):
                chunk = payload[start : start + WC_BATCH_SIZE]
                try:
                    response = self.http.post(endpoint, json={"update": chunk})
                    response.raise_for_status()
                    results = response.json().get("update") or []
                except (httpx.HTTPError, ValueError, AttributeError) as exc:
                    errors.append(f"{endpoint}: {exc}")
                    continue
                for result in results:
                    if isinstance(result, dict) and result.get("error"):
                        message = result["error"].get("message") if isinstance(result["error"], dict) else result["error"]
                        errors.append(f"{endpoint} id={result.get('id')}: {message}")
                    else:
                        accepted += 1
        return accepted, errors


def _apply(updates: list[Update], report: dict[str, Any], apply: bool) -> None:
    report["applied"] = False
    if not apply or not updates:
        return
    writer = WooCommerceWriter()
    try:
        accepted, errors = writer.apply(updates)
    finally:
        writer.close()
    report.update(applied=True, accepted=accepted, write_errors=errors[:SAMPLE_SIZE], write_error_count=len(errors))


def _sample(updates: list[Update]) -> list[dict[str, Any]]:
    return [
        {"id": u.product.id, "sku": u.product.sku, "old": str(u.old), "new": str(u.new)}
        for u in updates[:SAMPLE_SIZE]
    ]


def _write_report(name: str, report: dict[str, Any]) -> None:
    with contextlib.suppress(OSError):
        (state_dir() / f"last_{name}.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
        )


# --- jobs --------------------------------------------------------------------------


@contextlib.contextmanager
def job_lock(name: str) -> Iterator[bool]:
    """Non-blocking per-job lock; yields False when another run still holds it."""
    if fcntl is None:
        yield True
        return
    with open(state_dir() / f"{name}.lock", "w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True


def run_catalog_sync(session: Session, apply: bool | None = None) -> dict[str, Any]:
    apply = settings.sync_apply if apply is None else apply
    started = time.monotonic()
    client = RahkaranPool(settings.sync_rahkaran_sessions, timeout=120.0)
    try:
        client.login()
        catalog = build_catalog(client)
        products = load_site_products(session)
        found = resolve_missing(client, catalog, (p.sku for p in products))
    finally:
        client.close()
    save_catalog(catalog)

    report: dict[str, Any] = {
        "job": "catalog",
        "rahkaran_products": len(catalog),
        "site_products": len(products),
        "matched_by_barcode_lookup": found,
        "unmatched_skus": sum(1 for p in products if p.sku not in catalog),
        "prices_enabled": settings.sync_prices,
    }
    if settings.sync_prices:
        updates, skipped, unresolved = diff_prices(products, catalog)
        report.update(
            price_changes=len(updates),
            price_changes_sample=_sample(updates),
            price_skipped_too_large=len(skipped),
            price_skipped_sample=_sample(skipped),
            price_no_round_vat=len(unresolved),
            price_no_round_vat_sample=[
                {"id": p.id, "sku": p.sku, "fee": str(catalog[p.sku].fee), "site": str(p.regular_price)}
                for p in unresolved[:SAMPLE_SIZE]
            ],
            sale_not_below_new_regular=sum(
                1 for u in updates if u.product.sale_price and u.product.sale_price >= u.new
            ),
        )
        _apply(updates, report, apply)
    report["seconds"] = round(time.monotonic() - started, 1)
    _write_report("catalog", report)
    return report


def run_stock_sync(session: Session, apply: bool | None = None) -> dict[str, Any]:
    apply = settings.sync_apply if apply is None else apply
    started = time.monotonic()
    products = load_site_products(session)
    managed = [p for p in products if p.manage_stock]
    cached = load_catalog()
    client = RahkaranPool(settings.sync_rahkaran_sessions)
    try:
        client.login()
        # Without a catalog yet, every SKU is resolved by barcode (slower first run).
        catalog = cached[0] if cached else {}
        resolve_missing(client, catalog, (p.sku for p in managed))
        sku_to_product_id = {p.sku: catalog[p.sku].product_id for p in managed if p.sku in catalog}
        quantities, failed = fetch_quantities(client, sku_to_product_id)
    finally:
        client.close()

    updates = diff_stock(managed, quantities)
    report: dict[str, Any] = {
        "job": "stock",
        "stores": stock_store_ids(),
        "site_products": len(products),
        "managed_stock": len(managed),
        "not_managed_stock": len(products) - len(managed),
        "unmatched_skus": sum(1 for p in managed if p.sku not in sku_to_product_id),
        "rahkaran_lookups_failed": len(failed),
        "stock_changes": len(updates),
        "to_out_of_stock": sum(1 for u in updates if u.new == 0),
        "back_in_stock": sum(1 for u in updates if (u.old or 0) <= 0 < u.new),
        "stock_changes_sample": _sample(updates),
    }
    _apply(updates, report, apply)
    report["seconds"] = round(time.monotonic() - started, 1)
    _write_report("stock", report)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one Rahkaran -> WooCommerce sync job.")
    parser.add_argument("job", choices=["stock", "catalog"])
    parser.add_argument("--apply", action="store_true", help="write changes (default: dry-run)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)

    from app.db.session import SessionLocal

    with SessionLocal() as session:
        runner = run_stock_sync if args.job == "stock" else run_catalog_sync
        report = runner(session, apply=args.apply)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
