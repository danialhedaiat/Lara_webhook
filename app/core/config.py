from datetime import datetime
from decimal import Decimal
from urllib.parse import quote
from zoneinfo import ZoneInfo

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")
    app_name: str = "Lara Webhook"
    app_env: str = "local"
    # Time zone for times the service reports or compares with WordPress dates
    # (WordPress stores post_date in its own time zone, Asia/Tehran here).
    app_timezone: str = "Asia/Tehran"
    # Prometheus metrics port, separate from the API so it is never proxied publicly.
    # 0 turns it off. Only the API process (lara_webhook) serves it.
    metrics_port: int = 0

    db_name: str = "wordpress_db"
    db_user: str = "wordpress_app"
    db_password: str = "change-this-password"
    db_port: int = 3306
    db_host: str = "127.0.0.1"

    woocommerce_webhook_secret: str = ""
    rabbitmq_host: str = "127.0.0.1"
    rabbitmq_port: int = 5672
    rabbitmq_username: str = "lara_worker"
    rabbitmq_password: str = "change-this-password"
    rabbitmq_vhost: str = "lara"

    rahkaran_base_url: str = "https://rahkaran.tezlabs.com/"
    rahkaran_username: str = ""
    rahkaran_password: str = ""
    rahkaran_machine_name: str = "hq-c328"
    rahkaran_store_id: int = 4
    rahkaran_inventory_id: int = 4
    rahkaran_sales_area_id: int = 1
    rahkaran_sales_agent_id: int = 37
    rahkaran_document_pattern_id: int = 1
    rahkaran_currency_id: int = 1
    rahkaran_settlement_policy_id: int = 13
    rahkaran_third_party_settlement_policy_id: int = 12
    rahkaran_third_party_payment_type: int = 4
    rahkaran_bank_ref: int = 19
    rahkaran_bank_account_ref: int = 6
    rahkaran_default_customer_id: int = 1
    rahkaran_amount_multiplier: Decimal = Decimal("10")
    rahkaran_total_tolerance: Decimal = Decimal("1")

    # Rahkaran -> WooCommerce stock/price sync (app/services/stock_sync.py).
    # Off-by-default writes: with SYNC_APPLY=false the tasks only log what they would change.
    sync_enabled: bool = True
    sync_apply: bool = False
    sync_prices: bool = False
    # Rahkaran stores summed into site stock (ESales /remainings): Doman 27 + Sana 18.
    sync_stock_store_ids: str = "27,18"
    # Retail shop whose prices the site uses (ESales /price).
    sync_retail_shop_id: int = 4
    sync_sale_prices: bool = True
    # Subtract what open site orders already took from stock (their ``_reduced_stock``)
    # until Rahkaran has invoiced them. Read only: orders are never changed.
    sync_reserve_open_orders: bool = False
    sync_open_order_statuses: str = "wc-processing,wc-on-hold"
    sync_open_order_max_age_days: int = 30
    # Products per ESales /remainings or /price request.
    sync_batch_size: int = 100
    sync_concurrency: int = 10
    # Separate Rahkaran logins used in parallel; Rahkaran serializes requests per session.
    sync_rahkaran_sessions: int = 10
    sync_stock_interval_seconds: int = 180
    # Rahkaran answers a 100-product /remainings batch in ~14 s at night but ~40 s in
    # business hours, slower still under parallel load; cut-off batches are skipped.
    sync_stock_timeout_seconds: float = 180.0
    # Token for POST /sync/rahkaran/{job} (header X-Sync-Token); empty disables the endpoint.
    sync_trigger_token: str = ""
    # A manual run waits this long for a scheduled run of the same job to finish.
    sync_manual_wait_seconds: int = 600
    sync_catalog_interval_seconds: int = 900
    sync_products_page_size: int = 500
    sync_state_dir: str = "/tmp/lara_sync"
    # Cache for the sync's barcode -> product map (docker-compose sets redis://redis:6379/0).
    redis_url: str = "redis://127.0.0.1:6379/0"

    @property
    def celery_broker_url(self) -> str:
        username = quote(self.rabbitmq_username, safe="")
        password = quote(self.rabbitmq_password, safe="")
        vhost = quote(self.rabbitmq_vhost, safe="")
        return f"amqp://{username}:{password}@{self.rabbitmq_host}:{self.rabbitmq_port}/{vhost}"


settings = Settings()


def local_now() -> datetime:
    """Now in ``APP_TIMEZONE`` (aware), whatever time zone the container runs in."""
    return datetime.now(ZoneInfo(settings.app_timezone))
