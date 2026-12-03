import json
import re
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
    def __init__(self) -> None:
        self.base_url = settings.rahkaran_base_url.rstrip("/")
        self.authentication_url = self.base_url + "/Services/Framework/AuthenticationService.svc"
        self.retail_url = self.base_url + "/Services/Retail/ESales.svc"
        self.cashier_url = self.base_url + "/Retail/CashRegisterManagement/Services/RetailAuthenticationServices.svc"
        self.http = httpx.Client(
            timeout=httpx.Timeout(30.0, connect=5.0),
            follow_redirects=False,
        )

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
