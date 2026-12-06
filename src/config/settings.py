"""Centralized Pydantic settings supporting LocalStack, AWS, and local_fs backends."""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables or .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Storage & AWS / LocalStack
    storage_backend: Literal["localstack", "aws", "local_fs"] = "localstack"
    s3_bucket: str = "ecommerce-lakehouse"
    aws_region: str = "us-east-1"
    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"
    localstack_endpoint: str = "http://localhost:4566"
    local_data_dir: str = "./data/lakehouse"

    # PostgreSQL (Audit Log)
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "lakehouse_audit"
    postgres_user: str = "lakehouse"
    postgres_password: str = "lakehouse_pass"

    # Ingestion API
    fx_api_url: str = "https://api.frankfurter.app/latest?from=USD"

    # GenAI Assistant
    llm_provider: Literal["gemini", "openai", "ollama", "mock"] = "mock"
    gemini_api_key: str = ""
    gemini_model: str = "gemini-3.5-flash-lite"
    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    ollama_base_url: str = "http://localhost:11434"
    ollama_model: str = "llama3.1"

    @property
    def is_s3(self) -> bool:
        """Return True when backed by S3 (LocalStack or AWS)."""
        return self.storage_backend in ("localstack", "aws")

    @property
    def postgres_dsn(self) -> str:
        """Build PostgreSQL connection URI."""
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @staticmethod
    def hive_partition_subpath(batch_date: str) -> str:
        """Convert YYYY-MM-DD into Hive partition path year=YYYY/month=MM/day=DD."""
        year, month, day = batch_date.split("-")
        return f"year={year}/month={month}/day={day}"

    def spark_uri(self, relative_path: str) -> str:
        """Resolve a lakehouse subpath for PySpark (s3a:// or absolute local path)."""
        clean = relative_path.lstrip("/")
        if self.is_s3:
            return f"s3a://{self.s3_bucket}/{clean}"
        return str(Path(self.local_data_dir).resolve() / clean)

    def duckdb_uri(self, relative_path: str) -> str:
        """Resolve a lakehouse subpath for DuckDB (s3:// or absolute local path)."""
        clean = relative_path.lstrip("/")
        if self.is_s3:
            return f"s3://{self.s3_bucket}/{clean}"
        return str(Path(self.local_data_dir).resolve() / clean)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings instance."""
    return Settings()
