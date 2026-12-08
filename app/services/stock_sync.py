"""Rahkaran -> WooCommerce stock and price sync.

Two jobs, both driven by Celery beat (``app/tasks/sync.py``), reading Rahkaran's
ESales services:

* stock: for every published WooCommerce product/variation with a SKU and managed
  stock, reads ESales ``/remainings`` for the stores in ``SYNC_STOCK_STORE_IDS``
  (Doman 27 + Sana 18), sums them and updates the ones that differ. With
  ``SYNC_RESERVE_OPEN_ORDERS`` the units held by open site orders are subtracted first.
* catalog: reads every Rahkaran retail product (barcode -> productId; pages fetched in
  parallel), caches the map in Redis (``app/services/sync_cache.py``) and, when ``SYNC_PRICES`` is on, reads ESales ``/price`` for
  ``SYNC_RETAIL_SHOP_ID`` and updates regular and sale prices that differ.

The site SKU is the Rahkaran barcode (``productNumber``). ``/price`` returns rial:
``consumerFee`` is the VAT-inclusive list price (Rahkaran applies 9% or 10% per
product), ``fee`` the same pre-VAT, and ``netOfFee`` the pre-VAT price after
``discount``. Site prices are toman.

Reads come from the WordPress database and writes go straight back into it in bulk
(``app/services/wc_db_writer.py``). Nothing is written unless ``SYNC_APPLY`` is true
(or ``--apply`` on the command line).
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import queue
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import and_, func, select
from sqlalchemy.orm import Session, aliased

from app.core.config import local_now, settings
from app.models.wordpress import (
    WooCommerceOrderItem,
    WooCommerceOrderItemMeta,
    WordPressPost,
    WordPressPostMeta,
)
from app.services.rahkaran import RahkaranClient, RahkaranError
from app.services.sync_cache import SyncCache
from app.services.wc_db_writer import apply_updates

try:  # Linux containers; the lock is a no-op where fcntl is missing (Windows dev).
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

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
    backorders: str = "no"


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

    Stores are summed before clamping: a negative store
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


def diff_stock(
    products: Iterable[SiteProduct], quantities: dict[str, int], reserved: dict[int, int] | None = None
) -> list[Update]:
    """``quantities``: SKU -> Rahkaran quantity; SKUs missing from it are left alone.

    ``reserved``: product/variation id -> units held by open site orders, subtracted
    from the Rahkaran quantity (never below 0).
    """
    reserved = reserved or {}
    updates = []
    for product in products:
        if not product.manage_stock or product.sku not in quantities:
            continue
        target = max(0, quantities[product.sku] - reserved.get(product.id, 0))
        if product.stock != target:
            updates.append(Update(product, "stock_quantity", product.stock, target))
    return updates


def diff_prices(products: Iterable[SiteProduct], prices: dict[str, ShopPrice]) -> list[Update]:
    """Every regular (and, with ``SYNC_SALE_PRICES``, sale) price that differs from Rahkaran."""
    updates: list[Update] = []
    for product in products:
        price = prices.get(product.sku)
        if price is None:
            continue
        if product.regular_price != price.regular:
            updates.append(Update(product, "regular_price", product.regular_price, price.regular))
        if settings.sync_sale_prices and product.sale_price != price.sale:
            updates.append(Update(product, "sale_price", product.sale_price, price.sale))
    return updates


def chunks(items: list[Any], size: int) -> list[list[Any]]:
    size = max(1, size)
    return [items[i : i + size] for i in range(0, len(items), size)]


# --- site (WordPress DB) ------------------------------------------------------

PRODUCT_TYPES = ("product", "product_variation")
VISIBLE_STATUSES = ("publish", "private")


def _meta(key: str):
    """An aliased ``wp_postmeta`` row for ``key`` and its join condition to ``WordPressPost``."""
    alias = aliased(WordPressPostMeta)
    return alias, and_(alias.post_id == WordPressPost.id, alias.meta_key == key)


def load_site_products(session: Session) -> list[SiteProduct]:
    sku, sku_on = _meta("_sku")
    manage, manage_on = _meta("_manage_stock")
    stock, stock_on = _meta("_stock")
    regular, regular_on = _meta("_regular_price")
    sale, sale_on = _meta("_sale_price")
    backorders, backorders_on = _meta("_backorders")
    query = (
        select(
            WordPressPost.id,
            WordPressPost.post_parent,
            WordPressPost.post_type,
            func.trim(sku.meta_value).label("sku"),
            manage.meta_value.label("manage_stock"),
            stock.meta_value.label("stock"),
            regular.meta_value.label("regular_price"),
            sale.meta_value.label("sale_price"),
            backorders.meta_value.label("backorders"),
        )
        .join(sku, sku_on)
        .outerjoin(manage, manage_on)
        .outerjoin(stock, stock_on)
        .outerjoin(regular, regular_on)
        .outerjoin(sale, sale_on)
        .outerjoin(backorders, backorders_on)
        .where(
            WordPressPost.post_type.in_(PRODUCT_TYPES),
            WordPressPost.post_status.in_(VISIBLE_STATUSES),
            func.trim(sku.meta_value) != "",
        )
    )
    products = []
    for row in session.execute(query):
        stock_value = to_decimal(row.stock)
        products.append(
            SiteProduct(
                id=int(row.id),
                parent_id=int(row.post_parent),
                post_type=row.post_type,
                sku=str(row.sku),
                manage_stock=row.manage_stock == "yes",
                stock=int(stock_value) if stock_value is not None else None,
                regular_price=to_decimal(row.regular_price),
                sale_price=to_decimal(row.sale_price),
                backorders=row.backorders or "no",
            )
        )
    parents = session.scalars(
        select(WordPressPost.post_parent)
        .where(
            WordPressPost.post_type == "product_variation",
            WordPressPost.post_status.in_(VISIBLE_STATUSES),
        )
        .distinct()
    )
    return drop_variable_parents(products, {int(p) for p in parents})


# --- Rahkaran -------------------------------------------------------------------


def open_order_statuses() -> list[str]:
    return [s.strip() for s in settings.sync_open_order_statuses.split(",") if s.strip()]


def reserved_by_open_orders(session: Session, now: datetime | None = None) -> dict[int, int]:
    """Product/variation id -> units that open orders took from WooCommerce stock.

    Uses each line's ``_reduced_stock`` (set when WooCommerce reduced stock, removed when
    it restored it), so lines that never touched stock count for nothing. Orders older
    than ``SYNC_OPEN_ORDER_MAX_AGE_DAYS`` are ignored so a stuck order cannot hold stock
    forever. Legacy (posts) order storage only; this site has HPOS off.
    """
    statuses = open_order_statuses()
    if not statuses:
        return {}
    now = now or local_now().replace(tzinfo=None)  # post_date is naive WordPress local time
    item = WooCommerceOrderItem
    reduced, variation, product = (aliased(WooCommerceOrderItemMeta) for _ in range(3))

    def meta(alias, key):
        return and_(alias.order_item_id == item.order_item_id, alias.meta_key == key)

    rows = session.execute(
        select(variation.meta_value, product.meta_value, reduced.meta_value)
        .select_from(item)
        .join(WordPressPost, WordPressPost.id == item.order_id)
        .join(reduced, meta(reduced, "_reduced_stock"))
        .outerjoin(variation, meta(variation, "_variation_id"))
        .outerjoin(product, meta(product, "_product_id"))
        .where(
            item.order_item_type == "line_item",
            WordPressPost.post_type == "shop_order",
            WordPressPost.post_status.in_(statuses),
            WordPressPost.post_date >= now - timedelta(days=settings.sync_open_order_max_age_days),
            WordPressPost.post_date <= now + timedelta(days=1),  # some legacy rows have far-future dates
        )
    ).all()
    totals: dict[int, Decimal] = defaultdict(Decimal)
    for variation_id, product_id, units in rows:
        target = to_int(variation_id) or to_int(product_id)
        amount = to_decimal(units)
        if target and amount and amount > 0:
            totals[target] += amount
    return {key: int(value) for key, value in totals.items() if int(value) > 0}


def to_int(value: Any) -> int | None:
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return number or None


def state_dir() -> Path:
    path = Path(settings.sync_state_dir)
    path.mkdir(parents=True, exist_ok=True)
    return path


def build_catalog(client: RahkaranPool) -> dict[str, int]:
    """Barcode (``productNumber``) -> Rahkaran productId for every retail product."""
    catalog: dict[str, int] = {}
    for item in client.fetch_products(settings.sync_products_page_size):
        barcode = str(item.get("productNumber") or "").strip()
        try:
            product_id = int(item.get("productId"))
        except (TypeError, ValueError):
            continue
        if barcode:
            catalog[barcode] = product_id
    return catalog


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

    def fetch_products(self, page_size: int) -> list[dict[str, Any]]:
        """Every ``GetProducts`` page, one wave of pages per round across all sessions.

        The total is unknown up front, so pages are requested ``len(clients)`` at a time
        until a wave contains a short page. Any failed page fails the whole fetch: a
        partial catalog would make products look unknown to Rahkaran.
        """
        products: list[dict[str, Any]] = []
        wave = len(self.clients)
        first = 1
        with ThreadPoolExecutor(max_workers=wave) as pool:
            while True:
                pages = range(first, first + wave)
                results = list(pool.map(lambda page: self._call("get_products_page", page, page_size), pages))
                for items in results:
                    products.extend(items)
                    if len(items) < page_size:
                        return products
                first += wave

    def get_product_by_barcode(self, barcode: str) -> dict[str, Any] | None:
        return self._call("get_product_by_barcode", barcode)

    def get_remainings(self, product_ids: list[int], store_ids: list[int]) -> list[dict[str, Any]]:
        return self._call("get_remainings", product_ids, store_ids)

    def get_prices(self, product_ids: list[int], retail_shop_id: int) -> list[dict[str, Any]]:
        return self._call("get_prices", product_ids, retail_shop_id)


def _stopwatch(timings: dict[str, float]) -> Callable[[str], None]:
    """``lap(name)`` records the seconds since the previous lap under ``name``."""
    last = [time.monotonic()]

    def lap(name: str) -> None:
        now = time.monotonic()
        timings[name] = round(now - last[0], 1)
        last[0] = now

    return lap


def _parallel(fn: Callable[[Any], Any], items: list[Any]) -> Iterator[tuple[Any, Any, Exception | None]]:
    def call(item: Any) -> tuple[Any, Any, Exception | None]:
        try:
            return item, fn(item), None
        except (httpx.HTTPError, RahkaranError) as exc:
            return item, None, exc

    with ThreadPoolExecutor(max_workers=max(1, settings.sync_concurrency)) as pool:
        yield from pool.map(call, items)


def resolve_missing(
    client: RahkaranPool,
    catalog: dict[str, int],
    skus: Iterable[str],
    cache: SyncCache | None = None,
    recheck_missing: bool = False,
) -> int:
    """Look up site SKUs absent from the catalog by barcode; returns how many were found.

    With a cache, earlier answers (found or not found) are reused and only new SKUs go
    to Rahkaran. Failed lookups are not remembered, so they are retried next run.
    """
    missing = sorted({sku for sku in skus if sku not in catalog})
    known_missing: set[str] = set()
    if cache is not None:
        cached, known_missing = cache.cached_barcodes(missing)
        catalog.update(cached)
    if recheck_missing:  # manual runs: a product may have just been added in Rahkaran
        known_missing = set()
    to_ask = [sku for sku in missing if sku not in catalog and sku not in known_missing]
    found: dict[str, int] = {}
    not_found: list[str] = []
    for sku, product, error in _parallel(client.get_product_by_barcode, to_ask):
        if error is not None:
            continue
        if product:
            found[sku] = int(product["productId"])
        else:
            not_found.append(sku)
    catalog.update(found)
    if cache is not None:
        cache.remember_barcodes(found, not_found)
    return sum(1 for sku in missing if sku in catalog)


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


def _apply(session: Session, updates: list[Update], report: dict[str, Any], apply: bool) -> None:
    report["applied"] = False
    if not apply or not updates:
        return
    written, errors = apply_updates(session, updates)
    report.update(applied=True, products_written=written, write_errors=errors[:SAMPLE_SIZE], write_error_count=len(errors))


def _sample(updates: list[Update]) -> list[dict[str, Any]]:
    return [
        {"id": u.product.id, "sku": u.product.sku, "field": u.field, "old": str(u.old), "new": str(u.new)}
        for u in updates[:SAMPLE_SIZE]
    ]


def _write_report(name: str, report: dict[str, Any]) -> None:
    report["finished_at"] = local_now().isoformat(timespec="seconds")
    SyncCache().save_report(name, report)
    with contextlib.suppress(OSError):
        (state_dir() / f"last_{name}.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
        )


# --- jobs --------------------------------------------------------------------------


@contextlib.contextmanager
def job_lock(name: str, wait_seconds: float = 0) -> Iterator[bool]:
    """Per-job lock; yields False when another run still holds it after ``wait_seconds``."""
    if fcntl is None:
        yield True
        return
    deadline = time.monotonic() + wait_seconds
    with open(state_dir() / f"{name}.lock", "w") as handle:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    yield False
                    return
                time.sleep(2)
        yield True


def run_catalog_sync(session: Session, apply: bool | None = None, manual: bool = False) -> dict[str, Any]:
    apply = settings.sync_apply if apply is None else apply
    started = time.monotonic()
    timings: dict[str, float] = {}
    lap = _stopwatch(timings)
    cache = SyncCache()
    products = load_site_products(session)
    client = RahkaranPool(settings.sync_rahkaran_sessions, timeout=120.0)
    try:
        client.login()
        lap("login")
        catalog = build_catalog(client)
        lap("products")
        found = resolve_missing(client, catalog, (p.sku for p in products), cache, recheck_missing=manual)
        lap("barcode_lookups")
        cached = cache.save_catalog(catalog)
        report: dict[str, Any] = {
            "job": "catalog",
            "rahkaran_products": len(catalog),
            "site_products": len(products),
            "matched_by_barcode_lookup": found,
            "unmatched_skus": sum(1 for p in products if p.sku not in catalog),
            "catalog_cached": cached,
            "prices_enabled": settings.sync_prices,
        }
        if settings.sync_prices:
            sku_to_product_id = {p.sku: catalog[p.sku] for p in products if p.sku in catalog}
            prices, no_price = fetch_prices(client, sku_to_product_id)
            lap("prices")
    finally:
        client.close()

    if settings.sync_prices:
        updates = diff_prices(products, prices)
        report.update(
            retail_shop_id=settings.sync_retail_shop_id,
            no_rahkaran_price=len(no_price),
            products_with_sale=sum(1 for p in prices.values() if p.sale is not None),
            regular_price_changes=sum(1 for u in updates if u.field == "regular_price"),
            sale_price_changes=sum(1 for u in updates if u.field == "sale_price"),
            sale_added=sum(1 for u in updates if u.field == "sale_price" and u.old is None),
            sale_changed=sum(1 for u in updates if u.field == "sale_price" and None not in (u.old, u.new)),
            sale_removed=sum(1 for u in updates if u.field == "sale_price" and u.new is None),
            price_changes_sample=_sample(updates),
        )
        _apply(session, updates, report, apply)
        lap("write")
    report["timings"] = timings
    report["seconds"] = round(time.monotonic() - started, 1)
    _write_report("catalog", report)
    return report


def run_stock_sync(session: Session, apply: bool | None = None, manual: bool = False) -> dict[str, Any]:
    apply = settings.sync_apply if apply is None else apply
    started = time.monotonic()
    products = load_site_products(session)
    managed = [p for p in products if p.manage_stock]
    client = RahkaranPool(settings.sync_rahkaran_sessions, timeout=settings.sync_stock_timeout_seconds)
    try:
        client.login()
        # Without a cached catalog every SKU is resolved by barcode (slower first run).
        cache = SyncCache()
        catalog = cache.load_catalog()
        resolve_missing(client, catalog, (p.sku for p in managed), cache, recheck_missing=manual)
        sku_to_product_id = {p.sku: catalog[p.sku] for p in managed if p.sku in catalog}
        quantities, failed = fetch_quantities(client, sku_to_product_id)
    finally:
        client.close()

    reserved = reserved_by_open_orders(session) if settings.sync_reserve_open_orders else {}
    updates = diff_stock(managed, quantities, reserved)
    reserved_ids = {p.id for p in managed if p.sku in quantities and reserved.get(p.id)}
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
        "open_orders_reserved": settings.sync_reserve_open_orders,
        "reserved_products": len(reserved_ids),
        "reserved_units": sum(reserved[i] for i in reserved_ids),
        "stock_changes_sample": _sample(updates),
    }
    _apply(session, updates, report, apply)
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
