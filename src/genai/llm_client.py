"""Multi-provider LLM client (Gemini, OpenAI, Ollama, and offline deterministic mock)."""

from __future__ import annotations

import json
import re
from typing import Any

import requests

from src.config.settings import Settings, get_settings


class LLMClient:
    """Unified interface across Gemini, OpenAI, Ollama, and mock providers."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()

    def generate(self, system_prompt: str, user_prompt: str, mode: str = "sql") -> str:
        """Generate text from the configured LLM provider."""
        provider = self.settings.llm_provider

        if provider == "gemini":
            if not self.settings.gemini_api_key:
                raise ValueError("GEMINI_API_KEY is not set in environment or .env.")
            from google import genai
            from google.genai import types

            client = genai.Client(api_key=self.settings.gemini_api_key)
            resp = client.models.generate_content(
                model=self.settings.gemini_model,
                contents=user_prompt,
                config=types.GenerateContentConfig(
                    system_instruction=system_prompt,
                    temperature=0.0,
                ),
            )
            return (resp.text or "").strip()

        if provider == "openai":
            if not self.settings.openai_api_key:
                raise ValueError("OPENAI_API_KEY is not set in environment or .env.")
            from openai import OpenAI

            client = OpenAI(api_key=self.settings.openai_api_key)
            resp = client.chat.completions.create(
                model=self.settings.openai_model,
                temperature=0.0,
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
            )
            return (resp.choices[0].message.content or "").strip()

        if provider == "ollama":
            resp = requests.post(
                f"{self.settings.ollama_base_url.rstrip('/')}/api/chat",
                json={
                    "model": self.settings.ollama_model,
                    "stream": False,
                    "options": {"temperature": 0},
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt},
                    ],
                },
                timeout=60,
            )
            resp.raise_for_status()
            return resp.json().get("message", {}).get("content", "").strip()

        # Offline deterministic fallback ("mock")
        if mode == "sql":
            return self._mock_text_to_sql(user_prompt)
        return self._mock_summarize(user_prompt)

    @staticmethod
    def _mock_text_to_sql(prompt: str) -> str:
        # Extract the user question line if wrapped in schema context
        q_match = re.search(r"User question:\s*(.+)", prompt, flags=re.IGNORECASE)
        q = (q_match.group(1) if q_match else prompt).lower()

        if any(k in q for k in ("quarantine", "dq", "quality", "pass rate", "failed")):
            if "reason" in q:
                return """
                SELECT
                    ingest_date,
                    quarantine_reason,
                    COUNT(*) AS failed_orders
                FROM quarantine_orders
                GROUP BY ingest_date, quarantine_reason
                ORDER BY ingest_date, failed_orders DESC
                """
            return """
            SELECT
                batch_date,
                entity,
                raw_rows,
                duplicate_rows,
                passed_rows,
                quarantined_rows,
                pass_rate_pct
            FROM dq_audit_log
            ORDER BY batch_date, entity
            """

        if any(k in q for k in ("scd", "history", "tier change", "changed", "address")):
            return """
            SELECT
                customer_id,
                full_name,
                loyalty_tier,
                city,
                effective_start_date,
                effective_end_date,
                is_current
            FROM dim_customers
            WHERE customer_id IN (
                SELECT customer_id
                FROM dim_customers
                GROUP BY customer_id
                HAVING COUNT(*) > 1
            )
            ORDER BY customer_id, effective_start_date
            """

        if any(k in q for k in ("tier", "loyalty")):
            return """
            SELECT
                c.loyalty_tier,
                COUNT(DISTINCT f.order_id) AS total_orders,
                ROUND(SUM(f.usd_amount), 2) AS total_usd_revenue,
                ROUND(AVG(f.usd_amount), 2) AS avg_order_value_usd
            FROM fact_orders f
            JOIN dim_customers c ON f.customer_sk = c.customer_sk
            GROUP BY c.loyalty_tier
            ORDER BY total_usd_revenue DESC
            """

        if any(k in q for k in ("product", "category", "top selling", "best")):
            return """
            SELECT
                p.category,
                p.product_name,
                SUM(f.quantity) AS units_sold,
                ROUND(SUM(f.usd_amount), 2) AS total_usd_revenue
            FROM fact_orders f
            JOIN dim_products p ON f.product_sk = p.product_sk
            GROUP BY p.category, p.product_name
            ORDER BY total_usd_revenue DESC
            LIMIT 10
            """

        if any(k in q for k in ("currency", "fx")):
            return """
            SELECT
                original_currency,
                COUNT(*) AS order_count,
                ROUND(SUM(original_amount), 2) AS total_original_amount,
                ROUND(SUM(usd_amount), 2) AS total_usd_revenue
            FROM fact_orders
            GROUP BY original_currency
            ORDER BY total_usd_revenue DESC
            """

        return """
        SELECT
            d.full_date AS order_date,
            COUNT(DISTINCT f.order_id) AS total_orders,
            ROUND(SUM(f.usd_amount), 2) AS daily_usd_revenue,
            ROUND(AVG(f.usd_amount), 2) AS avg_order_value_usd
        FROM fact_orders f
        JOIN dim_date d ON f.date_key = d.date_key
        GROUP BY d.full_date
        ORDER BY d.full_date
        """

    @staticmethod
    def _mock_summarize(prompt: str) -> str:
        # Extract JSON rows from summary prompt
        match = re.search(r"Result rows \(JSON\):\s*(\[.*\])", prompt, flags=re.DOTALL)
        if not match:
            return "Query executed successfully against the Gold/Audit lakehouse."
        try:
            rows: list[dict[str, Any]] = json.loads(match.group(1))
        except json.JSONDecodeError:
            return "Query executed successfully against the Gold/Audit lakehouse."

        if not rows:
            return "No matching records were returned for this query."

        top = rows[0]
        summary_parts = [f"Returned {len(rows)} row(s)."]
        kv_preview = ", ".join(f"{k}={v}" for k, v in list(top.items())[:5])
        summary_parts.append(f"Top record: {kv_preview}.")
        return " ".join(summary_parts)
