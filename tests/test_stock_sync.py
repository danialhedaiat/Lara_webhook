import json
from decimal import Decimal

import httpx

from app.core.config import settings
from app.services import stock_sync
from app.services.rahkaran import RahkaranClient
from app.services.stock_sync import (
    ShopPrice,
    SiteProduct,
    Update,
    diff_prices,
    diff_stock,
    drop_variable_parents,
    fetch_prices,
    fetch_quantities,
    shop_price,
    sum_remainings,
)


def product(id=1, sku="111", manage_stock=True, stock=0, regular="100000", sale=None,
            post_type="product", parent_id=0):
    return SiteProduct(
        id=id,
        parent_id=parent_id,
        post_type=post_type,
        sku=sku,
        manage_stock=manage_stock,
        stock=stock,
        regular_price=Decimal(regular) if regular is not None else None,
        sale_price=Decimal(sale) if sale is not None else None,
    )


# --- prices (ESales /price rows seen on the live system) ---------------------------


def test_shop_price_uses_consumer_fee_with_its_own_vat():
    # 9% product: fee 20,183,486 rial pre-VAT, consumerFee 22,000,000 rial.
    row = {"itemId": 19814, "fee": 20183486.0, "discount": 0.0, "netOfFee": 20183486.0, "consumerFee": 22000000.0}
    assert shop_price(row) == ShopPrice(Decimal(2200000), None)


def test_shop_price_sale_uses_product_vat_ratio():
    # 10% product with a discount: 10,818,182 * 14,000,000 / 12,727,273 -> 11,900,000 rial.
    row = {"itemId": 14125, "fee": 12727273.0, "discount": 1909091.0, "netOfFee": 10818182.0, "consumerFee": 14000000.0}
    assert shop_price(row) == ShopPrice(Decimal(1400000), Decimal(1190000))
    # Same discount on a 9% product must not be grossed up with 10%.
    row9 = {"fee": 20183486.0, "discount": 2018349.0, "netOfFee": 18165137.0, "consumerFee": 22000000.0}
    assert shop_price(row9).sale == Decimal(1980000)


def test_shop_price_ignores_lower_net_without_discount_and_missing_price():
    assert shop_price({"fee": 100, "discount": 0, "netOfFee": 50, "consumerFee": 110}).sale is None
    assert shop_price({"fee": 0, "discount": 0, "netOfFee": 0, "consumerFee": 0}) is None


def test_diff_prices_can_leave_sale_prices_alone(monkeypatch):
    monkeypatch.setattr(settings, "sync_sale_prices", False)
    prices = {"c": ShopPrice(Decimal(1400000), Decimal(1190000))}
    products = [product(id=3, sku="c", regular="1300000", sale="840000")]
    updates = diff_prices(products, prices)
    assert [(u.field, u.new) for u in updates] == [("regular_price", Decimal(1400000))]


def test_diff_prices_updates_regular_and_sale_whatever_the_size(monkeypatch):
    monkeypatch.setattr(settings, "sync_sale_prices", True)
    prices = {
        "a": ShopPrice(Decimal(109900), None),
        "b": ShopPrice(Decimal(109900), None),
        "c": ShopPrice(Decimal(1400000), Decimal(1190000)),
        "d": ShopPrice(Decimal(109900), None),
        "e": ShopPrice(Decimal(500000), None),
    }
    products = [
        product(id=1, sku="a", regular="100000"),                # regular changes
        product(id=2, sku="b", regular="109900"),                # in sync
        product(id=3, sku="c", regular="1400000"),               # sale appears
        product(id=4, sku="d", regular="20000"),                 # +449%: still applied
        product(id=5, sku="e", regular="500000", sale="450000"),  # sale ended: cleared
        product(id=6, sku="zz", regular="1"),                    # not in Rahkaran
    ]
    updates = diff_prices(products, prices)
    assert [(u.product.id, u.field, u.new) for u in updates] == [
        (1, "regular_price", Decimal(109900)),
        (3, "sale_price", Decimal(1190000)),
        (4, "regular_price", Decimal(109900)),
        (5, "sale_price", None),
    ]


# --- stock ----------------------------------------------------------------------------


def test_sum_remainings_sums_stores_then_clamps():
    rows = [
        {"productId": 14125, "storeId": 27, "remainings": 5.0},
        {"productId": 14125, "storeId": 18, "remainings": 1.0},
        {"productId": 7, "storeId": 27, "remainings": -3.0},
        {"productId": 7, "storeId": 18, "remainings": 2.0},
        {"productId": 8, "storeId": 27, "remainings": 2.7},
        {"productId": None, "remainings": 4},
    ]
    assert sum_remainings(rows) == {14125: 6, 7: 0, 8: 2}


def test_diff_stock_only_touches_managed_and_known_skus():
    products = [
        product(id=1, sku="a", stock=0),
        product(id=2, sku="b", stock=5),
        product(id=3, sku="c", stock=1, manage_stock=False),
        product(id=4, sku="d", stock=7),  # lookup failed: absent from quantities
        product(id=5, sku="e", stock=None),
    ]
    updates = diff_stock(products, {"a": 38, "b": 5, "c": 9, "e": 0})
    assert [(u.product.id, u.old, u.new) for u in updates] == [(1, 0, 38), (5, None, 0)]


def test_drop_variable_parents():
    products = [
        product(id=1, sku="parent"),
        product(id=2, sku="v1", post_type="product_variation", parent_id=1),
        product(id=3, sku="simple"),
    ]
    assert [p.id for p in drop_variable_parents(products, {1})] == [2, 3]


class FakePool:
    def __init__(self, fail_batch_with=None):
        self.fail_batch_with = fail_batch_with
        self.calls = []

    def get_remainings(self, product_ids, store_ids):
        self.calls.append((list(product_ids), list(store_ids)))
        if self.fail_batch_with in product_ids:
            raise httpx.ReadTimeout("slow")
        return [{"productId": p, "storeId": s, "remainings": p} for p in product_ids for s in store_ids]

    def get_prices(self, product_ids, retail_shop_id):
        return [{"itemId": p, "fee": 1000, "discount": 0, "netOfFee": 1000, "consumerFee": 1100}
                for p in product_ids if p != 3]


def test_fetch_quantities_batches_and_never_zeroes_failed_batches(monkeypatch):
    monkeypatch.setattr(settings, "sync_batch_size", 2)
    monkeypatch.setattr(settings, "sync_stock_store_ids", "27,18")
    pool = FakePool(fail_batch_with=3)
    quantities, failed = fetch_quantities(pool, {"a": 1, "a2": 1, "b": 2, "c": 3, "d": 4})
    assert quantities == {"a": 2, "a2": 2, "b": 4}  # summed over two stores
    assert sorted(failed) == ["c", "d"]  # products 3 and 4 shared the failed batch
    assert sorted(len(ids) for ids, _ in pool.calls) == [2, 2]
    assert all(stores == [27, 18] for _, stores in pool.calls)


def test_fetch_prices_reports_products_without_price(monkeypatch):
    monkeypatch.setattr(settings, "sync_batch_size", 100)
    prices, missing = fetch_prices(FakePool(), {"a": 1, "b": 3})
    assert prices == {"a": ShopPrice(Decimal(110), None)}
    assert missing == ["b"]


class FakeRedis:
    """The handful of Redis commands SyncCache uses, kept in dicts (values as str)."""

    def __init__(self, broken=False):
        self.hashes, self.strings, self.ttl, self.broken = {}, {}, {}, broken

    def _check(self):
        if self.broken:
            import redis

            raise redis.ConnectionError("down")

    def pipeline(self):
        return FakePipeline(self)

    def hgetall(self, key):
        self._check()
        return dict(self.hashes.get(key, {}))

    def hmget(self, key, fields):
        self._check()
        return [self.hashes.get(key, {}).get(f) for f in fields]

    def mget(self, keys):
        self._check()
        return [self.strings.get(k) for k in keys]


class FakePipeline:
    def __init__(self, r):
        self.r, self.ops = r, []

    def __getattr__(self, name):
        return lambda *args, **kwargs: self.ops.append((name, args, kwargs))

    def execute(self):
        self.r._check()
        for name, args, kwargs in self.ops:
            if name == "delete":
                self.r.hashes.pop(args[0], None)
            elif name == "hset":
                self.r.hashes.setdefault(args[0], {}).update({k: str(v) for k, v in kwargs["mapping"].items()})
            elif name == "rename":
                self.r.hashes[args[1]] = self.r.hashes.pop(args[0])
            elif name == "expire":
                self.r.ttl.setdefault(args[0], args[1])
            elif name == "set":
                self.r.strings[args[0]] = args[1]
                self.r.ttl[args[0]] = kwargs["ex"]


def test_cache_catalog_round_trip_replaces_the_old_map():
    from app.services.sync_cache import SyncCache

    cache = SyncCache(FakeRedis())
    assert cache.load_catalog() == {}
    assert cache.save_catalog({"123": 7, "456": 8})
    assert cache.save_catalog({"123": 9})
    assert cache.load_catalog() == {"123": 9}


def test_cache_degrades_to_nothing_when_redis_is_down():
    from app.services.sync_cache import SyncCache

    cache = SyncCache(FakeRedis(broken=True))
    assert cache.load_catalog() == {}
    assert cache.save_catalog({"1": 1}) is False
    assert cache.cached_barcodes(["a"]) == ({}, set())
    cache.remember_barcodes({"a": 1}, ["b"])  # no exception


class BarcodePool:
    def __init__(self, known, failing=()):
        self.known, self.failing, self.asked = known, set(failing), []

    def get_product_by_barcode(self, barcode):
        self.asked.append(barcode)
        if barcode in self.failing:
            raise httpx.ReadTimeout("slow")
        return {"productId": self.known[barcode]} if barcode in self.known else None


def test_resolve_missing_asks_rahkaran_once_then_uses_the_cache():
    from app.services.sync_cache import SyncCache

    cache = SyncCache(FakeRedis())
    pool = BarcodePool({"b": 2, "c": 3}, failing={"d"})
    catalog = {"a": 1}
    assert stock_sync.resolve_missing(pool, catalog, ["a", "b", "c", "x", "d"], cache) == 2
    assert catalog == {"a": 1, "b": 2, "c": 3}
    assert sorted(pool.asked) == ["b", "c", "d", "x"]

    pool.asked.clear()
    catalog = {"a": 1}
    assert stock_sync.resolve_missing(pool, catalog, ["a", "b", "c", "x", "d"], cache) == 2
    assert catalog == {"a": 1, "b": 2, "c": 3}
    assert pool.asked == ["d"]  # found and known-missing come from the cache; the failure is retried

    pool.asked.clear()
    catalog = {"a": 1}
    stock_sync.resolve_missing(pool, catalog, ["a", "b", "c", "x", "d"], cache, recheck_missing=True)
    assert sorted(pool.asked) == ["d", "x"]  # a manual run asks again about barcodes cached as unknown


def test_fetch_products_reads_pages_in_waves_until_a_short_page():
    class Client:
        def __init__(self, asked):
            self.asked = asked

        def get_products_page(self, page, page_size):
            self.asked.append(page)
            total = 7  # 3 full pages of 2, then a page of 1
            start = (page - 1) * page_size
            return [{"productId": i} for i in range(start + 1, min(start + page_size, total) + 1)]

    asked = []
    pool = stock_sync.RahkaranPool.__new__(stock_sync.RahkaranPool)
    pool.clients = [Client(asked), Client(asked)]
    import queue

    pool._free = queue.Queue()
    for c in pool.clients:
        pool._free.put(c)
    products = pool.fetch_products(page_size=2)
    assert [p["productId"] for p in products] == list(range(1, 8))
    assert sorted(asked) == [1, 2, 3, 4]  # two waves of two pages


def test_stock_store_ids(monkeypatch):
    monkeypatch.setattr(settings, "sync_stock_store_ids", "")
    assert stock_sync.stock_store_ids() == [settings.rahkaran_inventory_id]
    monkeypatch.setattr(settings, "sync_stock_store_ids", "27, 18")
    assert stock_sync.stock_store_ids() == [27, 18]


# --- Rahkaran client ------------------------------------------------------------------


def _client_with(handler):
    client = RahkaranClient()
    client.http = httpx.Client(transport=httpx.MockTransport(handler))
    return client


def test_get_remainings_payload_and_relogin(monkeypatch):
    calls = {"post": 0, "login": 0}
    seen = []

    def handler(request):
        calls["post"] += 1
        if calls["post"] == 1:
            return httpx.Response(401)
        seen.append((request.url.path, json.loads(request.content)))
        return httpx.Response(200, json={"result": [{"productId": 5, "storeId": 27, "remainings": 3.0}],
                                         "metadata": {"isSuccessfull": True}})

    client = _client_with(handler)
    monkeypatch.setattr(client, "_login", lambda: calls.__setitem__("login", calls["login"] + 1))
    assert client.get_remainings([5], [27, 18]) == [{"productId": 5, "storeId": 27, "remainings": 3.0}]
    assert calls == {"post": 2, "login": 1}
    assert seen == [("/Services/Retail/ESales.svc/remainings",
                     {"productRemainingDatas": [{"productId": 5, "storeId": 27}, {"productId": 5, "storeId": 18}]})]


def test_get_prices_payload_and_failure():
    seen = []

    def handler(request):
        body = json.loads(request.content)
        seen.append(body)
        if body["retailShopId"] == 99:
            return httpx.Response(200, json={"result": None, "metadata": {"isSuccessfull": False, "errorMessage": "x"}})
        return httpx.Response(200, json={"result": [{"itemId": 9}], "metadata": {"isSuccessfull": True}})

    client = _client_with(handler)
    assert client.get_prices([9], 4) == [{"itemId": 9}]
    assert seen[0]["items"] == [{"itemId": 9, "productId": 9, "unitId": 1, "quantity": 1}]
    assert seen[0]["retailShopId"] == 4
    try:
        client.get_prices([9], 99)
    except stock_sync.RahkaranError as exc:
        assert "x" in str(exc)
    else:
        raise AssertionError("expected RahkaranError")


def test_product_by_barcode_shapes():
    def handler(request):
        barcode = request.url.params["barcode"]
        if barcode == "dict":
            return httpx.Response(200, json={"result": {"product": {"productId": 14125, "fee": 1}}})
        if barcode == "list":
            return httpx.Response(200, json={"result": [{"productId": 9}]})
        return httpx.Response(200, json={"result": None})

    client = _client_with(handler)
    assert client.get_product_by_barcode("dict")["productId"] == 14125
    assert client.get_product_by_barcode("list")["productId"] == 9
    assert client.get_product_by_barcode("none") is None


def test_iter_products_pages_until_short_page():
    pages = {1: [{"productId": 1}, {"productId": 2}], 2: [{"productId": 3}]}

    def handler(request):
        return httpx.Response(200, json={"result": pages[int(request.url.params["page"])]})

    client = _client_with(handler)
    assert [p["productId"] for p in client.iter_products(page_size=2)] == [1, 2, 3]


# --- direct DB writer ----------------------------------------------------------------


def test_target_state_merges_updates_and_derives_status_and_active_price():
    from app.services.wc_db_writer import lookup_values, meta_values, target_states

    simple = product(id=1, sku="a", stock=3, regular="100000", sale="90000")
    variation = product(id=2, sku="v", stock=0, post_type="product_variation", parent_id=9)
    backorder = SiteProduct(3, 0, "product", "b", True, 2, Decimal(5), None, backorders="notify")
    states = {s.id: s for s in target_states([
        Update(simple, "stock_quantity", 3, 0),
        Update(simple, "regular_price", Decimal(100000), Decimal(120000)),
        Update(simple, "sale_price", Decimal(90000), None),
        Update(variation, "stock_quantity", 0, 4),
        Update(backorder, "stock_quantity", 2, 0),
    ])}
    assert meta_values(states[1]) == {
        "_stock": "0", "_stock_status": "outofstock",
        "_regular_price": "120000", "_sale_price": "", "_price": "120000",
        "_sale_price_dates_from": "", "_sale_price_dates_to": "",
    }
    assert lookup_values(states[1]) == {
        "stock_quantity": 0, "stock_status": "outofstock",
        "min_price": Decimal(120000), "max_price": Decimal(120000), "onsale": 0,
    }
    assert meta_values(states[2]) == {"_stock": "4", "_stock_status": "instock"}
    assert states[3].stock_status == "onbackorder"


def test_active_price_uses_sale_only_below_regular():
    from app.services.wc_db_writer import meta_values, target_states

    p = product(id=1, regular="100000", sale=None)
    (state,) = target_states([Update(p, "sale_price", None, Decimal(85000))])
    assert meta_values(state)["_price"] == "85000"
    (state,) = target_states([Update(p, "sale_price", None, Decimal(100000))])
    assert meta_values(state)["_sale_price"] == "" and meta_values(state)["_price"] == "100000"


def test_number_formatting():
    from app.services.wc_db_writer import number

    assert number(Decimal("109900.0000")) == "109900"
    assert number(Decimal("355045.90")) == "355045.9"
    assert number(0) == "0"
    assert number(None) == ""


# --- the DB writer against a real (SQLite) database built from the models ----------


def _wordpress_db():
    from datetime import datetime

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.db.session import Base
    from app.models.wordpress import (
        WooCommerceProductLookup,
        WordPressOption,
        WordPressPost,
        WordPressPostMeta,
        WordPressTerm,
        WordPressTermRelationship,
        WordPressTermTaxonomy,
    )

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    session = Session(engine)
    now = datetime(2026, 1, 1)

    def post(id_, post_type, parent=0, status="publish", date=now):
        blank = dict.fromkeys(
            ["post_content", "post_title", "post_excerpt", "post_password", "post_name", "to_ping", "pinged",
             "post_content_filtered", "guid", "post_mime_type"],
            "",
        )
        return WordPressPost(
            id=id_, post_author=1, post_date=date, post_date_gmt=date, post_modified=date, post_modified_gmt=date,
            post_status=status, comment_status="closed", ping_status="closed", post_parent=parent,
            menu_order=0, post_type=post_type, comment_count=0, **blank,
        )

    session.add_all([
        post(1, "product"),
        post(10, "product"),  # variable parent
        post(11, "product_variation", parent=10),
        post(12, "product_variation", parent=10),
        WordPressTerm(term_id=7, name="outofstock", slug="outofstock"),
        WordPressTermTaxonomy(term_taxonomy_id=9, term_id=7, taxonomy="product_visibility", count=0),
        WordPressOption(option_name="_transient_wc_var_prices_10", option_value="x"),
        WordPressOption(option_name="unrelated", option_value="keep"),
        WordPressOption(option_name="_transient_boom_pre_abc", option_value="<old price html>"),
        WordPressOption(option_name="_transient_timeout_boom_pre_abc", option_value="1"),
        WordPressOption(option_name="_transient_wc_products_onsale", option_value="a:0:{}"),
        WordPressOption(option_name="_transient_product-transient-version", option_value="1"),
        WordPressOption(option_name="boomerang_setting", option_value="keep"),  # not a boom_ transient
    ])
    meta = {
        1: {"_sku": "A", "_manage_stock": "yes", "_stock": "3", "_regular_price": "100", "_price": "100"},
        11: {"_sku": "B", "_manage_stock": "yes", "_stock": "2", "_regular_price": "50", "_price": "50"},
        12: {"_sku": "C", "_manage_stock": "yes", "_stock": "0", "_regular_price": "80", "_price": "80",
             "_backorders": "no"},
    }
    for post_id, values in meta.items():
        session.add_all(WordPressPostMeta(post_id=post_id, meta_key=k, meta_value=v) for k, v in values.items())
    for product_id, price, stock in ((1, 100, 3), (10, 50, None), (11, 50, 2), (12, 80, 0)):
        session.add(
            WooCommerceProductLookup(product_id=product_id, min_price=price, max_price=price, stock_quantity=stock)
        )
    session.add(WordPressTermRelationship(object_id=12, term_taxonomy_id=9))

    from app.models.wordpress import WooCommerceOrderItem, WooCommerceOrderItemMeta

    def order(id_, status, lines, date=now):
        session.add(post(id_, "shop_order", status=status, date=date))
        for n, (product_id, variation_id, reduced) in enumerate(lines):
            item_id = id_ * 10 + n
            session.add(WooCommerceOrderItem(order_item_id=item_id, order_id=id_, order_item_type="line_item"))
            meta = {"_product_id": product_id, "_variation_id": variation_id, "_qty": reduced or 1}
            if reduced is not None:
                meta["_reduced_stock"] = reduced
            session.add_all(
                WooCommerceOrderItemMeta(order_item_id=item_id, meta_key=k, meta_value=str(v)) for k, v in meta.items()
            )

    order(500, "wc-processing", [(10, 11, 2), (1, 0, 1)])  # variation 11 x2, simple product 1 x1
    order(501, "wc-on-hold", [(1, 0, 1)])
    order(502, "wc-completed", [(1, 0, 5)])  # final: Rahkaran has it
    order(503, "wc-processing", [(1, 0, None)])  # stock was never reduced
    order(504, "wc-processing", [(1, 0, 4)], date=datetime(2025, 6, 1))  # older than the max age
    session.commit()
    return session


def _meta(session, post_id, key):
    from sqlalchemy import select

    from app.models.wordpress import WordPressPostMeta

    return session.scalars(
        select(WordPressPostMeta.meta_value).where(
            WordPressPostMeta.post_id == post_id, WordPressPostMeta.meta_key == key
        )
    ).all()


def test_load_site_products_reads_meta_through_the_models():
    session = _wordpress_db()
    products = {p.sku: p for p in stock_sync.load_site_products(session)}
    assert set(products) == {"A", "B", "C"}
    assert products["A"].stock == 3 and products["A"].regular_price == Decimal("100")
    assert products["B"].parent_id == 10 and products["B"].post_type == "product_variation"
    assert products["C"].backorders == "no"


def test_apply_updates_writes_meta_lookup_visibility_and_parents(monkeypatch):
    from sqlalchemy import select

    from app.models.wordpress import (
        WooCommerceProductLookup,
        WordPressOption,
        WordPressTermRelationship,
        WordPressTermTaxonomy,
    )
    from app.services.wc_db_writer import apply_updates

    monkeypatch.setattr(settings, "sync_sale_prices", True)
    session = _wordpress_db()
    products = {p.sku: p for p in stock_sync.load_site_products(session)}
    updates = [
        stock_sync.Update(products["A"], "stock_quantity", 3, 0),  # sells out
        stock_sync.Update(products["A"], "sale_price", None, Decimal("90")),
        stock_sync.Update(products["B"], "stock_quantity", 2, 0),  # variation sells out
        stock_sync.Update(products["C"], "stock_quantity", 0, 4),  # variation back in stock
        stock_sync.Update(products["C"], "regular_price", Decimal("80"), Decimal("40")),
    ]
    written, errors = apply_updates(session, updates)
    assert (written, errors) == (3, [])

    assert _meta(session, 1, "_stock") == ["0"]
    assert _meta(session, 1, "_stock_status") == ["outofstock"]  # inserted: it had no row
    assert _meta(session, 1, "_sale_price") == ["90"] and _meta(session, 1, "_price") == ["90"]
    assert _meta(session, 1, "_sale_price_dates_from") == [""]
    assert _meta(session, 12, "_price") == ["40"] and _meta(session, 12, "_stock_status") == ["instock"]

    lookup = {r.product_id: r for r in session.scalars(select(WooCommerceProductLookup))}
    assert lookup[1].stock_status == "outofstock" and lookup[1].onsale == 1 and lookup[1].min_price == 90
    assert lookup[12].stock_quantity == 4 and lookup[12].min_price == 40
    # parent recomputed from its variations: cheapest price, in stock because 12 is
    assert lookup[10].min_price == 40 and lookup[10].max_price == 50 and lookup[10].stock_status == "instock"
    assert _meta(session, 10, "_price") == ["40"]

    tagged = set(session.scalars(select(WordPressTermRelationship.object_id)))
    assert tagged == {1, 11}
    assert session.scalar(select(WordPressTermTaxonomy.count)) == 2
    options = dict(session.execute(select(WordPressOption.option_name, WordPressOption.option_value)).all())
    # var-prices transient, Boom's cached product HTML and the on-sale list are gone
    assert set(options) == {"unrelated", "boomerang_setting", "_transient_product-transient-version"}
    assert options["_transient_product-transient-version"] != "1"  # product caches invalidated


def test_diff_stock_subtracts_open_order_reservations():
    products = [product(id=1, sku="a", stock=5), product(id=2, sku="b", stock=1)]
    updates = diff_stock(products, {"a": 7, "b": 2}, reserved={1: 2, 2: 9})
    assert [(u.product.id, u.new) for u in updates] == [(2, 0)]  # a: 7-2=5 unchanged; b: never below 0


def test_reserved_by_open_orders_counts_reduced_stock_of_recent_open_orders(monkeypatch):
    from datetime import datetime

    monkeypatch.setattr(settings, "sync_open_order_statuses", "wc-processing,wc-on-hold")
    monkeypatch.setattr(settings, "sync_open_order_max_age_days", 30)
    session = _wordpress_db()
    assert stock_sync.reserved_by_open_orders(session, now=datetime(2026, 1, 2)) == {11: 2, 1: 2}
    monkeypatch.setattr(settings, "sync_open_order_statuses", "")
    assert stock_sync.reserved_by_open_orders(session, now=datetime(2026, 1, 2)) == {}
