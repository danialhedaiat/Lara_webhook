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


def test_catalog_round_trip(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "sync_state_dir", str(tmp_path))
    stock_sync.save_catalog({"123": 7})
    assert stock_sync.load_catalog() == {"123": 7}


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


# --- WooCommerce writer -----------------------------------------------------------------


def test_woocommerce_writer_groups_variations_and_clears_sale(monkeypatch):
    monkeypatch.setattr(settings, "woocommerce_consumer_key", "ck")
    monkeypatch.setattr(settings, "woocommerce_consumer_secret", "cs")
    seen = []

    def handler(request):
        body = json.loads(request.content)
        seen.append((request.url.path, request.headers.get("x-forwarded-proto"), body))
        update = [{"id": i["id"]} for i in body["update"]]
        if request.url.path.endswith("/products/batch"):
            update[0] = {"id": update[0]["id"], "error": {"message": "nope"}}
        return httpx.Response(200, json={"update": update})

    writer = stock_sync.WooCommerceWriter()
    writer.http = httpx.Client(
        base_url="http://wordpress/wp-json/wc/v3",
        transport=httpx.MockTransport(handler),
        headers={"X-Forwarded-Proto": "https"},
    )
    simple = product(id=1, sku="a")
    variation = product(id=2, sku="v", post_type="product_variation", parent_id=9)
    accepted, errors = writer.apply([
        Update(simple, "stock_quantity", 0, 4),
        Update(simple, "regular_price", Decimal(1), Decimal(109900)),
        Update(simple, "sale_price", Decimal(90000), None),
        Update(variation, "stock_quantity", 1, 0),
    ])
    assert ("/wp-json/wc/v3/products/batch", "https",
            {"update": [{"id": 1, "stock_quantity": 4, "regular_price": "109900", "sale_price": ""}]}) in seen
    assert ("/wp-json/wc/v3/products/9/variations/batch", "https",
            {"update": [{"id": 2, "stock_quantity": 0}]}) in seen
    assert accepted == 1
    assert errors == ["/products/batch id=1: nope"]
