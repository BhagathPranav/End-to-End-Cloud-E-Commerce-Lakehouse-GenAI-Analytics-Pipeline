"""Shared pytest fixtures for local PySpark and lakehouse storage tests."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.config.settings import Settings
from src.spark.spark_session import build_spark_session


@pytest.fixture(scope="session")
def spark():
    """Session-scoped local PySpark session."""
    cfg = Settings(storage_backend="local_fs", local_data_dir="/tmp/lakehouse_test_session")
    session = build_spark_session(app_name="lakehouse-pytest", settings=cfg)
    yield session
    session.stop()


@pytest.fixture()
def lakehouse_settings(tmp_path: Path) -> Settings:
    """Per-test isolated Settings backed by tmp_path."""
    return Settings(
        storage_backend="local_fs",
        local_data_dir=str(tmp_path / "lakehouse"),
        llm_provider="mock",
    )
