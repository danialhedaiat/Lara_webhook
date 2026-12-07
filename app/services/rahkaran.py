import json
import re
import threading
from collections.abc import Iterator
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from app.core.config import settings


class RahkaranError(RuntimeError):
    pass


def _json_response(response: httpx.Response) -> Any:
    response.raise_for_status()
    try:
        return json.loads(response.content.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RahkaranError("Rahkaran returned invalid JSON") from exc


def _decimal(value: Any, field: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise RahkaranError(f"Invalid {field} in WooCommerce order") from exc
    if not result.is_finite():
        raise RahkaranError(f"Invalid {field} in WooCommerce order")
    return result


def _meta_values(order: dict[str, Any]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for item in order.get("meta_data") or []:
        if isinstance(item, dict) and item.get("key"):
            values[str(item["key"])] = item.get("value")
    return values


def _normalize_mobile(value: Any) -> str:
    digits = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")
    mobile = re.sub(r"\D+", "", str(value or "").translate(digits))
    if mobile.startswith("98") and len(mobile) == 12:
        mobile = "0" + mobile[2:]
    return mobile


class RahkaranClient:
    PRODUCTS_PATH = "/Retail/Api/Structure/ProductService.svc/GetProducts"
    PRODUCT_BY_BARCODE_PATH = "/Retail/Api/Structure/ProductService.svc/getProductByBarcode"

    def __init__(self, timeout: float = 30.0) -> None:
        self.base_url = settings.rahkaran_base_url.rstrip("/")
        self.authentication_url = self.base_url + "/Services/Framework/AuthenticationService.svc"
        self.retail_url = self.base_url + "/Services/Retail/ESales.svc"
        self.cashier_url = self.base_url + "/Retail/CashRegisterManagement/Services/RetailAuthenticationServices.svc"
        self.http = httpx.Client(
            timeout=httpx.Timeout(timeout, connect=5.0),
            follow_redirects=False,
        )
        self._login_lock = threading.Lock()
        self._login_generation = 0

    def close(self) -> None:
        self.http.close()

    def _login(self) -> None:
        if not settings.rahkaran_username or not settings.rahkaran_password:
            raise RahkaranError("Rahkaran credentials are not configured")

        session = _json_response(self.http.get(self.authentication_url + "/session"))
        session_id = str(session.get("id") or "")
        rsa_data = session.get("rsa") or {}
        modulus = str(rsa_data.get("M") or "").strip()
        exponent = str(rsa_data.get("E") or "").strip()
        if not session_id or not modulus or not exponent:
            raise RahkaranError("Rahkaran session response is missing RSA data")

        public_key = rsa.RSAPublicNumbers(
            int(exponent, 16), int(modulus, 16)
        ).public_key()
        encrypted_password = public_key.encrypt(
            f"{session_id}**{settings.rahkaran_password}".encode("utf-8"),
            padding.PKCS1v15(),
        ).hex().upper()
        login_response = self.http.post(
            self.authentication_url + "/login",
            json={
                "sessionId": session_id,
                "username": settings.rahkaran_username,
                "password": encrypted_password,
            },
        )
        login_response.raise_for_status()

        cashier_response = self.http.post(
            self.cashier_url + "/CashierLogin",
            json={"type": "object", "machineName": settings.rahkaran_machine_name},
        )
        cashier_response.raise_for_status()
        current_cashier = self.http.get(self.cashier_url + "/GetCurrentCashierCashRegister")
        current_cashier.raise_for_status()

    def login(self) -> None:
        with self._login_lock:
            self._login()
            self._login_generation += 1

    def _read(self, path: str, params: dict[str, Any]) -> Any:
        """GET a Retail API read endpoint and return its ``result``.

        Logs in again once when the session has expired (HTTP 401/403, or an
        HTML login page instead of JSON), so long sync runs survive a timeout.
        """
        for attempt in (1, 2):
            generation = self._login_generation
            response = self.http.get(self.base_url + path, params=params)
            expired = response.status_code in (401, 403) or (
                response.status_code == 200
                and "json" not in response.headers.get("content-type", "").lower()
                and response.content.lstrip()[:1] == b"<"
            )
            if expired and attempt == 1:
                with self._login_lock:
                    # Another thread may have logged in already while we waited.
                    if generation == self._login_generation:
                        self._login()
                        self._login_generation += 1
                continue
            body = _json_response(response)
            if not isinstance(body, dict):
                raise RahkaranError(f"Unexpected Rahkaran response from {path}")
            return body.get("result")
        raise RahkaranError(f"Rahkaran session could not be renewed for {path}")

    def iter_products(self, page_size: int = 500) -> Iterator[dict[str, Any]]:
        """Every retail product (productId, productNumber=barcode, fee in pre-VAT rial)."""
        page = 1
        while True:
            items = self.get_products_page(page, page_size)
            yield from items
            if len(items) < page_size:
                return
            page += 1

    def get_products_page(self, page: int, page_size: int = 500) -> list[dict[str, Any]]:
        """One page of ``GetProducts`` (1-based); a short page is the last one."""
        items = self._read(self.PRODUCTS_PATH, {"input": "", "page": page, "count": page_size})
        if not isinstance(items, list):
            raise RahkaranError("Rahkaran GetProducts did not return a list")
        return [item for item in items if isinstance(item, dict)]

    def get_product_by_barcode(self, barcode: str) -> dict[str, Any] | None:
        result = self._read(self.PRODUCT_BY_BARCODE_PATH, {"barcode": barcode, "page": 1, "count": 5})
        # Seen as {"product": {...}}; tolerate a plain list as well.
        if isinstance(result, dict):
            product = result.get("product")
        elif isinstance(result, list) and result:
            product = result[0]
        else:
            product = None
        return product if isinstance(product, dict) and product.get("productId") else None

    def _esales(self, path: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
        """POST an ESales read endpoint and return its ``result`` list (one re-login on 401/403)."""
        for attempt in (1, 2):
            generation = self._login_generation
            response = self.http.post(self.retail_url + path, json=payload)
            if response.status_code in (401, 403) and attempt == 1:
                with self._login_lock:
                    if generation == self._login_generation:
                        self._login()
                        self._login_generation += 1
                continue
            body = _json_response(response)
            metadata = (body.get("metadata") or {}) if isinstance(body, dict) else {}
            if not isinstance(body, dict) or metadata.get("isSuccessfull") is False:
                raise RahkaranError(f"Rahkaran {path} failed: {metadata.get('errorMessage') or 'bad response'}")
            result = body.get("result")
            return [row for row in result if isinstance(row, dict)] if isinstance(result, list) else []
        raise RahkaranError(f"Rahkaran session could not be renewed for {path}")

    def get_remainings(self, product_ids: list[int], store_ids: list[int]) -> list[dict[str, Any]]:
        """Stock per (productId, storeId) via ESales ``/remainings``: rows have ``remainings``.

        Unlike the Retail StoreService, this reads any store by id (e.g. Doman, 27),
        not only the stores attached to the cashier's register.
        """
        payload = {
            "productRemainingDatas": [
                {"productId": product_id, "storeId": store_id}
                for product_id in product_ids
                for store_id in store_ids
            ]
        }
        return self._esales("/remainings", payload)

    def get_prices(self, product_ids: list[int], retail_shop_id: int) -> list[dict[str, Any]]:
        """Shop prices via ESales ``/price``: rows have itemId, fee, discount, netOfFee, consumerFee (rial).

        ``consumerFee`` is the VAT-inclusive list price; ``netOfFee`` is after ``discount``, pre-VAT.
        """
        payload = {
            "customerId": settings.rahkaran_default_customer_id,
            "retailShopId": retail_shop_id,
            "items": [
                {"itemId": product_id, "productId": product_id, "unitId": 1, "quantity": 1}
                for product_id in product_ids
            ],
        }
        return self._esales("/price", payload)

    def _find_or_create_customer(self, order: dict[str, Any]) -> int:
        billing = order.get("billing") or {}
        mobile = _normalize_mobile(billing.get("phone"))
        if not mobile:
            return settings.rahkaran_default_customer_id

        found = _json_response(
            self.http.get(self.retail_url + "/customers", params={"mobile": mobile})
        )
        results = found.get("result") if isinstance(found, dict) else None
        customer = results[0] if isinstance(results, list) and results else None
        if isinstance(customer, dict) and customer.get("id"):
            return int(customer["id"])

        metadata = _meta_values(order)
        new_customer = {
            "id": -1,
            "code": -1,
            "gender": "",
            "firstName": billing.get("first_name") or "",
            "lastName": billing.get("last_name") or "",
            "nationalCode": metadata.get("national_code") or metadata.get("_billing_national_code") or "",
            "birthdate": metadata.get("birthdate") or metadata.get("_billing_birthdate"),
            "mobile": mobile,
        }
        created = _json_response(self.http.post(self.retail_url + "/customer", json=new_customer))
        customer_id = created.get("result") if isinstance(created, dict) else None
        if not customer_id or not str(customer_id).isdigit():
            raise RahkaranError("Rahkaran did not return a customer id")
        return int(customer_id)

    def _find_product(self, sku: Any) -> tuple[int, int]:
        barcode = str(sku or "").strip()
        if not barcode:
            raise RahkaranError("WooCommerce line item is missing its SKU")
        response = _json_response(
            self.http.get(self.retail_url + "/products", params={"code": barcode})
        )
        results = response.get("result") if isinstance(response, dict) else None
        product = results[0] if isinstance(results, list) and results else None
        units = product.get("units") if isinstance(product, dict) else None
        unit_id = units[0].get("id") if isinstance(units, list) and units else None
        if not product or not product.get("id") or not unit_id:
            raise RahkaranError(f"Rahkaran product or unit was not found for SKU {barcode}")
        return int(product["id"]), int(unit_id)

    def _payment(self, order: dict[str, Any], amount: Decimal, today: str) -> tuple[dict[str, Any], int]:
        method = str(order.get("payment_method") or "").lower().replace("-", "").replace("_", "").replace(" ", "")
        transaction = str(order.get("transaction_id") or "").strip()
        order_number = str(order.get("number") or order.get("id") or "").strip()
        providers = (
            ("basalam", "BASALAM"),
            ("ozon", "OZON"),
            ("zarinplus", "ZARINPLUS"),
            ("digipay", "DIGIPAY"),
            ("snapp", "SNAPP-PAY"),
            ("keepa", "Kipaa"),
        )
        provider = next((label for key, label in providers if key in method), None)
        if provider:
            description = f"{provider}-lara-{order_number}"
            return (
                {
                    "key": "ThirdPartyCoupon",
                    "amount": float(amount),
                    "type": settings.rahkaran_third_party_payment_type,
                    "attr": {
                        "Number": transaction or None,
                        "Date": today,
                        "transactionNumber": transaction or None,
                        "trackingNumber": order_number or None,
                        "couponType": provider,
                        "Count": 1,
                        "Description": description,
                    },
                },
                settings.rahkaran_third_party_settlement_policy_id,
            )

        return (
            {
                "key": "EReceipt",
                "amount": float(amount),
                "type": 2,
                "attr": {
                    "date": today,
                    "transactionNumber": transaction,
                    "trackingNumber": order_number,
                    "bankRef": settings.rahkaran_bank_ref,
                    "bankAccountRef": settings.rahkaran_bank_account_ref,
                },
            },
            settings.rahkaran_settlement_policy_id,
        )

    def create_invoice(self, order: dict[str, Any]) -> str | None:
        try:
            order_id = int(order["id"])
        except (KeyError, TypeError, ValueError) as exc:
            raise RahkaranError("WooCommerce order id is missing or invalid") from exc
        if order_id <= 0:
            raise RahkaranError("WooCommerce order id must be positive")

        multiplier = settings.rahkaran_amount_multiplier
        target_total = _decimal(order.get("total"), "total") * multiplier
        if target_total < 0:
            raise RahkaranError("WooCommerce order total cannot be negative")

        line_items = order.get("line_items")
        if not isinstance(line_items, list) or not line_items:
            raise RahkaranError("WooCommerce order has no line items")
        normalized_lines: list[tuple[dict[str, Any], Decimal, Decimal]] = []
        for line in line_items:
            if not isinstance(line, dict):
                raise RahkaranError("WooCommerce line item is malformed")
            quantity = _decimal(line.get("quantity"), "line item quantity")
            if quantity <= 0:
                raise RahkaranError("WooCommerce line item quantity must be positive")
            sku = str(line.get("sku") or "").strip()
            if not sku:
                raise RahkaranError("WooCommerce line item is missing its SKU")
            line_total = _decimal(line.get("total", line.get("line_total")), "line item total") * multiplier
            normalized_lines.append((line, quantity, line_total))

        self._login()
        invoice_items: list[dict[str, Any]] = []
        for line, quantity, line_total in normalized_lines:
            product_id, unit_id = self._find_product(line["sku"])
            invoice_items.append(
                {
                    "productId": product_id,
                    "unitId": unit_id,
                    "quantity": float(quantity),
                    "storeId": settings.rahkaran_store_id,
                    "fee": float(max(Decimal("0"), line_total / quantity)),
                }
            )

        customer_id = self._find_or_create_customer(order)
        today = datetime.now(ZoneInfo("Asia/Tehran")).strftime("%Y-%m-%d")
        payment, settlement_policy_id = self._payment(order, target_total, today)
        document = {
            "customerId": customer_id,
            "currencyId": settings.rahkaran_currency_id,
            "date": today,
            "settlementPolicyId": settlement_policy_id,
            "storeId": settings.rahkaran_store_id,
            "inventoryId": settings.rahkaran_inventory_id,
            "documentPatternId": settings.rahkaran_document_pattern_id,
            "salesAreaId": settings.rahkaran_sales_area_id,
            "salesAgentId": settings.rahkaran_sales_agent_id,
            "cashierDiscount": 0,
            "items": invoice_items,
            "data": {"loyaltyProgramID": 1, "discountCards": []},
        }
        policy = _json_response(
            self.http.post(
                self.retail_url + "/policy",
                json={"document": document, "payments": [payment]},
            )
        )
        policy_result = policy.get("result") if isinstance(policy, dict) else None
        policy_metadata = (policy.get("metadata") or {}) if isinstance(policy, dict) else {}
        if not isinstance(policy_result, dict) or not policy_metadata.get("isSuccessfull"):
            error = policy_metadata.get("errorMessage")
            raise RahkaranError(f"Rahkaran policy calculation failed: {error or 'unknown error'}")

        net_price = _decimal(policy_result.get("netPrice"), "Rahkaran policy netPrice")
        if abs(net_price - target_total) > settings.rahkaran_total_tolerance:
            raise RahkaranError(
                f"Rahkaran calculated total {net_price} does not match WooCommerce total {target_total}; invoice was not saved"
            )

        policy_result["loyaltyProgramId"] = 1
        policy_result["cashierDiscount"] = 0
        policy_result["data"] = document["data"]
        policy_result["inventoryId"] = settings.rahkaran_inventory_id
        policy_result.pop("policies", None)
        for item in policy_result.get("items") or []:
            item["inventoryId"] = settings.rahkaran_inventory_id
            for item_policy in item.get("policies") or []:
                item_policy["isIncluded"] = 1
        payment["amount"] = float(net_price)

        saved = _json_response(
            self.http.post(
                self.retail_url + "/invoice",
                json={"document": policy_result, "payments": [payment]},
            )
        )
        saved_metadata = (saved.get("metadata") or {}) if isinstance(saved, dict) else {}
        if not isinstance(saved, dict) or not saved_metadata.get("isSuccessfull"):
            error = saved_metadata.get("errorMessage")
            raise RahkaranError(f"Rahkaran invoice creation failed: {error or 'unknown error'}")
        result = saved.get("result") or {}
        return str(result.get("number")) if isinstance(result, dict) and result.get("number") else None
