from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings resolved from environment variables and .env file.

    All fields map directly to uppercase env vars (e.g. ``http_timeout`` → ``HTTP_TIMEOUT``).
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # ── HTTP client ──────────────────────────────────────────────────────────
    http_timeout: int = Field(default=30, ge=1, le=300)
    http_max_retries: int = Field(default=3, ge=1, le=10)
    http_retry_min_wait: float = Field(default=1.0, ge=0.1)
    http_retry_max_wait: float = Field(default=30.0, ge=1.0)

    # ── Storage ───────────────────────────────────────────────────────────────
    raw_layer_path: str = Field(default="data/raw")
    bronze_layer_path: str = Field(default="data/bronze")
    silver_layer_path: str = Field(default="data/silver")
    gold_layer_path: str = Field(default="data/gold")

    # ── Spark ─────────────────────────────────────────────────────────────────
    spark_app_name: str = Field(default="engineering-data-project")
    spark_master: str = Field(default="local[*]")

    # ── Data Quality ──────────────────────────────────────────────────────────
    dq_critical_fail_threshold: float = Field(default=0.5, ge=0.0, le=1.0)

    # ── Logging ───────────────────────────────────────────────────────────────
    log_level: str = Field(default="INFO", pattern="^(DEBUG|INFO|WARNING|ERROR|CRITICAL)$")
    log_format: str = Field(default="json", pattern="^(json|console)$")
