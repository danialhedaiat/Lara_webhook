"""Rahkaran -> WooCommerce stock and price sync.

Two jobs, both driven by Celery beat (``app/tasks/sync.py``); the Rahkaran calls are
the ones the previous Laravel integration used (``ShopsSyncController``):

* stock: for every published WooCommerce product/variation with a SKU and managed
  stock, reads ESales ``/remainings`` for the stores in ``SYNC_STOCK_STORE_IDS``
  (Doman 27 + Sana 18), sums them and updates the ones that differ.
* catalog: reads every Rahkaran retail product (barcode -> productId), caches the map
  in ``SYNC_STATE_DIR`` and, when ``SYNC_PRICES`` is on, reads ESales ``/price`` for
  ``SYNC_RETAIL_SHOP_ID`` and updates regular and sale prices that differ.

The site SKU is the Rahkaran barcode (``productNumber``). ``/price`` returns rial:
``consumerFee`` is the VAT-inclusive list price (Rahkaran applies 9% or 10% per
product), ``fee`` the same pre-VAT, and ``netOfFee`` the pre-VAT price after
``discount``. Site prices are toman.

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
from collections.abc import Callable, Iterable, Iterator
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
class ShopPrice:
    regular: Decimal  # toman, VAT included
    sale: Decimal | None  # toman, only when Rahkaran returns a discount


@dataclass(frozen=True)
class Update:
    product: SiteProduct
    field: str  # "stock_quantity", "regular_price" or "sale_price"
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


def _ids(value: str) -> list[int]:
    return [int(x) for x in value.replace(" ", "").split(",") if x]


def stock_store_ids() -> list[int]:
    """``SYNC_STOCK_STORE_IDS`` (comma-separated), else ``RAHKARAN_INVENTORY_ID``."""
    return _ids(settings.sync_stock_store_ids) or [settings.rahkaran_inventory_id]


def sum_remainings(rows: Iterable[dict[str, Any]]) -> dict[int, int]:
    """productId -> whole units summed over the returned stores, never below 0.

    Stores are summed before clamping, as the Laravel sync did: a negative store
    (oversold) reduces what the other store can offer.
    """
    totals: dict[int, Decimal] = defaultdict(Decimal)
    for row in rows:
        try:
            product_id = int(row.get("productId"))
        except (TypeError, ValueError):
            continue
        totals[product_id] += to_decimal(row.get("remainings")) or Decimal(0)
    return {product_id: max(0, int(total)) for product_id, total in totals.items()}


def shop_price(row: dict[str, Any]) -> ShopPrice | None:
    """ESales ``/price`` row (rial) -> site prices (toman); None without a usable price."""
    multiplier = settings.rahkaran_amount_multiplier
    consumer = to_decimal(row.get("consumerFee")) or Decimal(0)
    fee = to_decimal(row.get("fee")) or Decimal(0)
    discount = to_decimal(row.get("discount")) or Decimal(0)
    net = to_decimal(row.get("netOfFee")) or Decimal(0)
    if consumer <= 0:
        return None
    regular = (consumer / multiplier).quantize(Decimal(1), rounding=ROUND_HALF_UP)
    sale = None
    # A lower netOfFee alone is not a discount (price lists, tax); only an explicit one is.
    if discount > 0 and net > 0 and fee > 0:
        # Apply the product's own VAT ratio (consumerFee / fee: 1.09 or 1.10).
        gross = net * consumer / fee
        sale = (gross / multiplier).quantize(Decimal(1), rounding=ROUND_HALF_UP)
        if sale >= regular:
            sale = None
    return ShopPrice(regular, sale)


def drop_variable_parents(products: Iterable[SiteProduct], parent_ids: set[int]) -> list[SiteProduct]:
    """Variable-product parents can carry a SKU, but stock and price live on the variations."""
    return [p for p in products if not (p.post_type == "product" and p.id in parent_ids)]


def diff_stock(products: Iterable[SiteProduct], quantities: dict[str, int]) -> list[Update]:
    """``quantities``: SKU -> Rahkaran quantity; SKUs missing from it are left alone."""
    updates = []
    for product in products:
        if not product.manage_stock or product.sku not in quantities:
            continue
        target = quantities[product.sku]
        if product.stock != target:
            updates.append(Update(product, "stock_quantity", product.stock, target))
    return updates


def diff_prices(
    products: Iterable[SiteProduct], prices: dict[str, ShopPrice]
) -> tuple[list[Update], list[Update]]:
    """Return (updates, skipped). A product whose regular price would move by more than
    ``SYNC_MAX_PRICE_CHANGE_RATIO`` is skipped entirely (regular and sale)."""
    updates: list[Update] = []
    skipped: list[Update] = []
    for product in products:
        price = prices.get(product.sku)
        if price is None:
            continue
        changes = []
        if product.regular_price != price.regular:
            changes.append(Update(product, "regular_price", product.regular_price, price.regular))
        if settings.sync_sale_prices and product.sale_price != price.sale:
            changes.append(Update(product, "sale_price", product.sale_price, price.sale))
        if not changes:
            continue
        current = product.regular_price
        if current and abs(price.regular - current) / current > settings.sync_max_price_change_ratio:
            skipped.extend(changes)
        else:
            updates.extend(changes)
    return updates, skipped


def chunks(items: list[Any], size: int) -> list[list[Any]]:
    size = max(1, size)
    return [items[i : i + size] for i in range(0, len(items), size)]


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


def build_catalog(client: RahkaranPool) -> dict[str, int]:
    """Barcode (``productNumber``) -> Rahkaran productId for every retail product."""
    catalog: dict[str, int] = {}
    for item in client.iter_products(settings.sync_products_page_size):
        barcode = str(item.get("productNumber") or "").strip()
        try:
            product_id = int(item.get("productId"))
        except (TypeError, ValueError):
            continue
        if barcode:
            catalog[barcode] = product_id
    return catalog


def save_catalog(catalog: dict[str, int]) -> None:
    path = state_dir() / CATALOG_FILE
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"built_at": time.time(), "products": catalog}), encoding="utf-8")
    os.replace(tmp, path)


def load_catalog() -> dict[str, int] | None:
    path = Path(settings.sync_state_dir) / CATALOG_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return {str(k): int(v) for k, v in data["products"].items()}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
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

    def get_remainings(self, product_ids: list[int], store_ids: list[int]) -> list[dict[str, Any]]:
        return self._call("get_remainings", product_ids, store_ids)

    def get_prices(self, product_ids: list[int], retail_shop_id: int) -> list[dict[str, Any]]:
        return self._call("get_prices", product_ids, retail_shop_id)


def _parallel(fn: Callable[[Any], Any], items: list[Any]) -> Iterator[tuple[Any, Any, Exception | None]]:
    def call(item: Any) -> tuple[Any, Any, Exception | None]:
        try:
            return item, fn(item), None
        except (httpx.HTTPError, RahkaranError) as exc:
            return item, None, exc

    with ThreadPoolExecutor(max_workers=max(1, settings.sync_concurrency)) as pool:
        yield from pool.map(call, items)


def resolve_missing(client: RahkaranPool, catalog: dict[str, int], skus: Iterable[str]) -> int:
    """Look up site SKUs absent from the catalog by barcode; returns how many were found."""
    missing = sorted({sku for sku in skus if sku not in catalog})
    found = 0
    for sku, product, error in _parallel(client.get_product_by_barcode, missing):
        if error is None and product:
            catalog[sku] = int(product["productId"])
            found += 1
    return found


def _by_product(sku_to_product_id: dict[str, int]) -> dict[int, list[str]]:
    by_product: dict[int, list[str]] = defaultdict(list)
    for sku, product_id in sku_to_product_id.items():
        by_product[product_id].append(sku)
    return by_product


def fetch_quantities(
    client: RahkaranPool, sku_to_product_id: dict[str, int]
) -> tuple[dict[str, int], list[str]]:
    """Return (sku -> summed quantity, failed skus). Failed SKUs must not be treated as 0."""
    store_ids = stock_store_ids()
    by_product = _by_product(sku_to_product_id)
    quantities: dict[str, int] = {}
    failed: list[str] = []
    batches = chunks(sorted(by_product), settings.sync_batch_size)
    for batch, rows, error in _parallel(lambda b: client.get_remainings(b, store_ids), batches):
        totals = sum_remainings(rows) if error is None else {}
        for product_id in batch:
            if product_id in totals:
                for sku in by_product[product_id]:
                    quantities[sku] = totals[product_id]
            else:
                failed.extend(by_product[product_id])
    return quantities, failed


def fetch_prices(
    client: RahkaranPool, sku_to_product_id: dict[str, int]
) -> tuple[dict[str, ShopPrice], list[str]]:
    """Return (sku -> site price, skus Rahkaran gave no usable price for)."""
    by_product = _by_product(sku_to_product_id)
    prices: dict[str, ShopPrice] = {}
    missing: list[str] = []
    batches = chunks(sorted(by_product), settings.sync_batch_size)
    shop_id = settings.sync_retail_shop_id
    for batch, rows, error in _parallel(lambda b: client.get_prices(b, shop_id), batches):
        found: dict[int, ShopPrice] = {}
        for row in rows or []:
            price = shop_price(row)
            with contextlib.suppress(TypeError, ValueError):
                if price is not None:
                    found[int(row.get("itemId"))] = price
        for product_id in batch:
            if product_id in found:
                for sku in by_product[product_id]:
                    prices[sku] = found[product_id]
            else:
                missing.extend(by_product[product_id])
    return prices, missing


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

    @staticmethod
    def _value(update: Update) -> Any:
        if update.field == "stock_quantity":
            return int(update.new)
        # WooCommerce clears a sale price with an empty string.
        return "" if update.new is None else str(update.new)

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
            item[update.field] = self._value(update)
        accepted = 0
        errors: list[str] = []
        for endpoint, items in groups.items():
            for chunk in chunks(list(items.values()), WC_BATCH_SIZE):
                try:
                    response = self.http.post(endpoint, json={"update": chunk})
                    response.raise_for_status()
                    results = response.json().get("update") or []
                except (httpx.HTTPError, ValueError, AttributeError) as exc:
                    errors.append(f"{endpoint}: {exc}")
                    continue
                for result in results:
                    if isinstance(result, dict) and result.get("error"):
                        error = result["error"]
                        message = error.get("message") if isinstance(error, dict) else error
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
        {"id": u.product.id, "sku": u.product.sku, "field": u.field, "old": str(u.old), "new": str(u.new)}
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
    products = load_site_products(session)
    client = RahkaranPool(settings.sync_rahkaran_sessions, timeout=120.0)
    try:
        client.login()
        catalog = build_catalog(client)
        found = resolve_missing(client, catalog, (p.sku for p in products))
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
            sku_to_product_id = {p.sku: catalog[p.sku] for p in products if p.sku in catalog}
            prices, no_price = fetch_prices(client, sku_to_product_id)
    finally:
        client.close()

    if settings.sync_prices:
        updates, skipped = diff_prices(products, prices)
        report.update(
            retail_shop_id=settings.sync_retail_shop_id,
            no_rahkaran_price=len(no_price),
            products_with_sale=sum(1 for p in prices.values() if p.sale is not None),
            regular_price_changes=sum(1 for u in updates if u.field == "regular_price"),
            sale_price_changes=sum(1 for u in updates if u.field == "sale_price"),
            price_changes_sample=_sample(updates),
            skipped_too_large=len({u.product.id for u in skipped}),
            skipped_sample=_sample(skipped),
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
    client = RahkaranPool(settings.sync_rahkaran_sessions, timeout=60.0)
    try:
        client.login()
        # Without a catalog yet, every SKU is resolved by barcode (slower first run).
        catalog = load_catalog() or {}
        resolve_missing(client, catalog, (p.sku for p in managed))
        sku_to_product_id = {p.sku: catalog[p.sku] for p in managed if p.sku in catalog}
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
