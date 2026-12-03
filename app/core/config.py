from decimal import Decimal
from urllib.parse import quote

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")
    app_name: str = "Lara Webhook"
    app_env: str = "local"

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

    @property
    def celery_broker_url(self) -> str:
        username = quote(self.rabbitmq_username, safe="")
        password = quote(self.rabbitmq_password, safe="")
        vhost = quote(self.rabbitmq_vhost, safe="")
        return f"amqp://{username}:{password}@{self.rabbitmq_host}:{self.rabbitmq_port}/{vhost}"


settings = Settings()
