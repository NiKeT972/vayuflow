"""Typed settings loaded from the environment / .env.

Secrets are ``SecretStr`` so they never show up in reprs or logs by accident.
"""

from __future__ import annotations

from functools import lru_cache
from urllib.parse import parse_qs, unquote, urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # sources
    data_gov_in_api_key: SecretStr | None = None
    data_gov_in_resource_id: str = "3b01bcb8-0b14-4abf-b6f2-c1bfd384ba69"
    openaq_api_key: SecretStr | None = None

    # area of interest
    aoi_lat: float = 19.0760
    aoi_lon: float = 72.8777
    aoi_radius_m: int = Field(default=25_000, le=25_000)  # OpenAQ hard cap
    cpcb_cities: str = "Mumbai"

    # storage. DATABASE_URL (a postgresql://user:pass@host/db?sslmode=require string, as Supabase
    # gives it) overrides the POSTGRES_* fields below; blank = use them.
    database_url: SecretStr | None = None
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "vayuflow"
    postgres_user: str = "vayuflow"
    postgres_password: SecretStr = SecretStr("change-me")
    postgres_sslmode: str = "prefer"  # hosted Postgres (Supabase) needs "require"
    # Blank = no MongoDB: bronze is the Parquet lake alone (the hosted GitHub Actions run)
    mongo_uri: SecretStr | None = SecretStr("mongodb://localhost:27017")
    mongo_db: str = "vayuflow"
    lake_root: str = "data/lake"

    # ingestion behaviour
    openaq_lookback_hours: int = 3  # re-pull recent hours to catch late-arriving data
    openaq_active_within_hours: int = 48  # skip sensors silent for longer than this
    open_meteo_lookback_hours: int = 3

    # silver
    silver_engine: str = "pandas"  # pandas | spark (falls back to pandas if Spark is missing)

    # orchestration (Prefect reads PREFECT_API_URL; the CLI passes this through)
    prefect_api_url: str | None = "http://localhost:4200/api"

    # alerts
    telegram_bot_token: SecretStr | None = None
    telegram_chat_id: str | None = None

    # status page (Phase 6): export status.json after each hourly run; deploy if a token is set
    status_export: bool = True
    vercel_token: SecretStr | None = None

    # streaming (Phase 7, --profile streaming): unset = the batch path runs without Kafka
    kafka_bootstrap: str | None = None  # e.g. localhost:9092 (host) or kafka:19092 (compose)
    kafka_topic_prefix: str = "vayuflow"

    # retention: delete warehouse rows older than this many days in the daily run.
    # Unset keeps everything (the laptop); the hosted copy uses 60 to fit Supabase's free 0.5 GB.
    retention_days: int | None = None

    # runtime
    log_level: str = "INFO"
    use_os_truststore: bool = True

    @field_validator(
        "data_gov_in_api_key",
        "openaq_api_key",
        "telegram_bot_token",
        "telegram_chat_id",
        "vercel_token",
        "kafka_bootstrap",
        "mongo_uri",
        "retention_days",
        "database_url",
        "prefect_api_url",
        mode="before",
    )
    @classmethod
    def _blank_is_unset(cls, v: object) -> object:
        # `KEY=` in .env yields "" - treat as not configured so the source is skipped.
        return None if isinstance(v, str) and not v.strip() else v

    @model_validator(mode="after")
    def _from_database_url(self) -> Settings:
        if self.database_url is None:
            return self
        u = urlsplit(self.database_url.get_secret_value())
        if u.scheme not in ("postgres", "postgresql") or not u.hostname:
            raise ValueError("DATABASE_URL must look like postgresql://user:pass@host/db")
        self.postgres_host = u.hostname
        self.postgres_port = u.port or 5432
        self.postgres_user = unquote(u.username or "")
        self.postgres_password = SecretStr(unquote(u.password or ""))
        self.postgres_db = u.path.lstrip("/") or "postgres"
        self.postgres_sslmode = parse_qs(u.query).get("sslmode", ["require"])[0]
        return self

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} dbname={self.postgres_db} "
            f"user={self.postgres_user} password={self.postgres_password.get_secret_value()} "
            f"sslmode={self.postgres_sslmode}"
        )

    @property
    def cpcb_city_list(self) -> list[str]:
        return [c.strip() for c in self.cpcb_cities.split(",") if c.strip()]

    def secret_values(self) -> list[str]:
        """All configured secret strings, used by the log redactor."""
        out: list[str] = []
        for value in (
            self.data_gov_in_api_key,
            self.openaq_api_key,
            self.telegram_bot_token,
            self.postgres_password,
        ):
            if value is not None and len(value.get_secret_value()) >= 6:
                out.append(value.get_secret_value())
        return out


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    settings = Settings()
    if settings.use_os_truststore:
        # Windows antivirus (e.g. Avast HTTPS scanning) re-signs TLS with a root CA that
        # lives only in the OS store; certifi doesn't know it. truststore makes Python's
        # ssl module verify against the OS store instead.
        import truststore

        truststore.inject_into_ssl()
    return settings
