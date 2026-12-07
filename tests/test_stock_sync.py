from decimal import Decimal

import httpx

from app.core.config import settings
from app.services import stock_sync
from app.services.rahkaran import RahkaranClient
from app.services.stock_sync import (
    CatalogEntry,
    SiteProduct,
    diff_prices,
    diff_stock,
    drop_variable_parents,
    fetch_quantities,
    site_price,
    store_quantity,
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


def test_site_price_matches_live_site_prices():
    # Verified against the live site: Rahkaran fee (pre-VAT rial) -> site price (toman).
    assert site_price(Decimal(999090)) == Decimal(109900)  # 10%
    assert site_price(Decimal("12727272.727273")) == Decimal(1400000)  # 10%
    assert site_price(Decimal(20183486)) == Decimal(2200000)  # 9%


def test_site_price_none_when_no_rate_is_round():
    assert site_price(Decimal(1234567)) is None
    assert site_price(Decimal(37962963), current=Decimal(4100000)) is None


def test_site_price_finer_step_and_exact_match():
    # Live examples: 5,412,385 * 1.09 = 5,899,499.65 rial -> 589,950 toman (50-toman step).
    assert site_price(Decimal(5412385)) == Decimal(589950)
    # Not round at any step, but the site already equals fee * 1.1 to the toman: keep it.
    assert site_price(Decimal("16426573.2"), current=Decimal(1806923)) == Decimal(1806923)
    assert site_price(Decimal("16426573.2")) is None


def test_site_price_prefers_current_price_when_both_rates_round():
    # 11,000,000 rial: 10% -> 1,210,000 toman, 9% -> 1,199,000 toman; both round.
    assert site_price(Decimal(11000000)) == Decimal(1210000)
    assert site_price(Decimal(11000000), current=Decimal(1199000)) == Decimal(1199000)


def test_store_quantity_sums_configured_stores_and_clamps():
    rows = [
        {"StoreID": 1, "RemainingQuantity": 90},
        {"StoreID": 4, "RemainingQuantity": 38.0},
        {"StoreID": 18, "RemainingQuantity": 5},
    ]
    assert store_quantity(rows, [4]) == 38
    assert store_quantity(rows, [4, 18]) == 43
    assert store_quantity([{"StoreID": 4, "RemainingQuantity": None}], [4]) == 0
    assert store_quantity([{"StoreID": 4, "RemainingQuantity": -3}, {"StoreID": 18, "RemainingQuantity": 2}], [4, 18]) == 2
    assert store_quantity([{"StoreID": 1, "RemainingQuantity": 5}], [4]) == 0
    assert store_quantity([{"StoreID": 4, "RemainingQuantity": 2.7}], [4]) == 2


def test_stock_store_ids(monkeypatch):
    monkeypatch.setattr(settings, "sync_stock_store_ids", "")
    assert stock_sync.stock_store_ids() == [settings.rahkaran_inventory_id]
    monkeypatch.setattr(settings, "sync_stock_store_ids", "4, 18")
    assert stock_sync.stock_store_ids() == [4, 18]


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


def test_diff_prices_skips_large_jumps_and_zero_fees():
    catalog = {
        "a": CatalogEntry(10, Decimal(999090)),  # -> 109900
        "b": CatalogEntry(11, Decimal(999090)),
        "c": CatalogEntry(12, Decimal(0)),
        "d": CatalogEntry(13, Decimal(999090)),
        "e": CatalogEntry(14, Decimal(999090)),
    }
    products = [
        product(id=1, sku="a", regular="100000"),  # +9.9% -> update
        product(id=2, sku="b", regular="109900"),  # equal -> nothing
        product(id=3, sku="c", regular="5000"),    # no Rahkaran price -> nothing
        product(id=4, sku="d", regular="20000"),   # +449% -> skipped
        product(id=5, sku="e", regular=None),      # no price yet -> update
        product(id=6, sku="zz", regular="1"),      # unknown SKU -> nothing
    ]
    updates, skipped, unresolved = diff_prices(products, catalog)
    assert [(u.product.id, u.new) for u in updates] == [(1, Decimal(109900)), (5, Decimal(109900))]
    assert [u.product.id for u in skipped] == [4]
    assert unresolved == []


def test_drop_variable_parents():
    products = [
        product(id=1, sku="parent"),
        product(id=2, sku="v1", post_type="product_variation", parent_id=1),
        product(id=3, sku="simple"),
    ]
    assert [p.id for p in drop_variable_parents(products, {1})] == [2, 3]


def test_fetch_quantities_never_zeroes_failed_lookups(monkeypatch):
    class FakeClient:
        def get_remaining_quantities(self, product_id):
            if product_id == 2:
                raise httpx.ReadTimeout("slow")
            return [{"StoreID": settings.rahkaran_inventory_id, "RemainingQuantity": product_id * 10}]

    quantities, failed = fetch_quantities(FakeClient(), {"a": 1, "b": 2, "c": 3, "a2": 1})
    assert quantities == {"a": 10, "a2": 10, "c": 30}
    assert failed == ["b"]


def test_catalog_round_trip(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "sync_state_dir", str(tmp_path))
    stock_sync.save_catalog({"123": CatalogEntry(7, Decimal("999090.5"))})
    catalog, built_at = stock_sync.load_catalog()
    assert catalog == {"123": CatalogEntry(7, Decimal("999090.5"))}
    assert built_at > 0


def _client_with(handler):
    client = RahkaranClient()
    client.http = httpx.Client(transport=httpx.MockTransport(handler))
    return client


def test_read_relogs_once_when_session_expired(monkeypatch):
    calls = {"stock": 0, "login": 0}

    def handler(request):
        calls["stock"] += 1
        if calls["stock"] == 1:
            return httpx.Response(401)
        return httpx.Response(200, json={"result": [{"StoreID": 4, "RemainingQuantity": 3}]})

    client = _client_with(handler)
    monkeypatch.setattr(client, "_login", lambda: calls.__setitem__("login", calls["login"] + 1))
    assert client.get_remaining_quantities(5) == [{"StoreID": 4, "RemainingQuantity": 3}]
    assert calls == {"stock": 2, "login": 1}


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


def test_woocommerce_writer_groups_variations(monkeypatch):
    monkeypatch.setattr(settings, "woocommerce_consumer_key", "ck")
    monkeypatch.setattr(settings, "woocommerce_consumer_secret", "cs")
    seen = []

    def handler(request):
        import json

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
        stock_sync.Update(simple, "stock_quantity", 0, 4),
        stock_sync.Update(simple, "regular_price", Decimal(1), Decimal(109900)),
        stock_sync.Update(variation, "stock_quantity", 1, 0),
    ])
    assert ("/wp-json/wc/v3/products/batch", "https",
            {"update": [{"id": 1, "stock_quantity": 4, "regular_price": "109900"}]}) in seen
    assert ("/wp-json/wc/v3/products/9/variations/batch", "https",
            {"update": [{"id": 2, "stock_quantity": 0}]}) in seen
    assert accepted == 1
    assert errors == ["/products/batch id=1: nope"]
