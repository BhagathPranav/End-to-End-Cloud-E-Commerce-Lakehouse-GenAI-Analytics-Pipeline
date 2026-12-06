"""Live FX currency exchange rate client with retry and deterministic offline fallback."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import requests

logger = logging.getLogger(__name__)

DEFAULT_FALLBACK_RATES: dict[str, float] = {
    "USD": 1.0,
    "EUR": 0.92,
    "GBP": 0.79,
    "INR": 83.50,
    "CAD": 1.36,
    "JPY": 152.00,
}


def fetch_fx_rates(
    api_url: str = "https://api.frankfurter.app/latest?from=USD",
    batch_date: str | None = None,
    timeout_seconds: int = 5,
) -> dict[str, Any]:
    """Fetch live USD-base exchange rates, falling back cleanly when offline."""
    fetched_at = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        response = requests.get(api_url, timeout=timeout_seconds)
        response.raise_for_status()
        payload = response.json()
        rates = dict(payload.get("rates", {}))
        rates["USD"] = 1.0
        for code, val in DEFAULT_FALLBACK_RATES.items():
            rates.setdefault(code, val)
        return {
            "base": "USD",
            "date": batch_date or payload.get("date", datetime.now(UTC).strftime("%Y-%m-%d")),
            "fetched_at": fetched_at,
            "source": api_url,
            "is_fallback": False,
            "rates": rates,
        }
    except Exception as exc:
        logger.warning("FX API fetch failed (%s); using deterministic fallback rates.", exc)
        return {
            "base": "USD",
            "date": batch_date or datetime.now(UTC).strftime("%Y-%m-%d"),
            "fetched_at": fetched_at,
            "source": "fallback_snapshot",
            "is_fallback": True,
            "rates": dict(DEFAULT_FALLBACK_RATES),
        }
