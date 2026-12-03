from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")
    app_name: str = "Lara Webhook"
    app_env: str = "local"
    database_url: str = "mysql+pymysql://wordpress_app:change-this-password@127.0.0.1:3306/wordpress_db"
    rahkaran_base_url: str = "https://rahkaran.tezlabs.com/"
    rahkaran_username: str = ""
    rahkaran_password: str = ""


settings = Settings()
