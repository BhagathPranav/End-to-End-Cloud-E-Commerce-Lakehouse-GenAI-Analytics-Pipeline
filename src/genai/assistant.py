"""GenAI Text-to-SQL Assistant: schema introspection, AST validation, DuckDB execution, and insight synthesis."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass

import duckdb
import pandas as pd

from src.config.settings import Settings, get_settings
from src.genai.llm_client import LLMClient
from src.genai.sql_guardrails import ALLOWED_TABLES, SQLValidationError, validate_and_sanitize_sql
from src.warehouse.duckdb_client import create_duckdb_connection


@dataclass
class AssistantResponse:
    """Structured output from one Text-to-SQL assistant turn."""

    question: str
    sql: str
    data: pd.DataFrame
    insight: str
    provider: str
    retried: bool = False


SQL_SYSTEM_PROMPT = """You are an expert Analytics Engineer writing DuckDB SQL for an E-Commerce Lakehouse.
Rules:
1. Return ONLY a single valid DuckDB SELECT or WITH (CTE) query. No prose or explanations.
2. Only query the provided tables/views. Never use read_parquet/read_csv or write statements.
3. For historical customer loyalty_tier or address at the time of an order, join fact_orders.customer_sk = dim_customers.customer_sk.
4. For current customer state, filter dim_customers.is_current = TRUE.
5. For USD revenue analytics, use fact_orders.usd_amount.
"""

INSIGHT_SYSTEM_PROMPT = """You are a senior Data & Analytics Lead.
Summarize the SQL query results concisely in 2-4 sentences, highlighting key KPIs, trends, or data quality anomalies.
Cite ONLY numbers present in the provided result rows."""


def build_schema_context(conn: duckdb.DuckDBPyConnection) -> str:
    """Introspect registered lakehouse views and key categorical values."""
    sections: list[str] = []
    for tbl in sorted(ALLOWED_TABLES):
        try:
            cols_df = conn.execute(f"DESCRIBE {tbl}").fetchdf()
            col_strs = [f"{r['column_name']} ({r['column_type']})" for _, r in cols_df.iterrows()]
            sections.append(f"- {tbl}: " + ", ".join(col_strs))
        except Exception:
            continue

    sample_queries = {
        "dim_customers.loyalty_tier": "SELECT DISTINCT loyalty_tier FROM dim_customers WHERE loyalty_tier IS NOT NULL LIMIT 10",
        "dim_products.category": "SELECT DISTINCT category FROM dim_products WHERE category IS NOT NULL LIMIT 10",
        "fact_orders.original_currency": "SELECT DISTINCT original_currency FROM fact_orders WHERE original_currency IS NOT NULL LIMIT 10",
        "dq_audit_log.entity": "SELECT DISTINCT entity FROM dq_audit_log WHERE entity IS NOT NULL LIMIT 10",
    }
    samples: list[str] = []
    for label, q in sample_queries.items():
        try:
            vals = [row[0] for row in conn.execute(q).fetchall()]
            if vals:
                samples.append(f"- {label}: {vals}")
        except Exception:
            pass

    ctx = "Tables:\n" + "\n".join(sections)
    if samples:
        ctx += "\n\nKnown values:\n" + "\n".join(samples)
    return ctx


class GenAIAssistant:
    """Natural-language Text-to-SQL and executive summary assistant."""

    def __init__(
        self,
        settings: Settings | None = None,
        llm_client: LLMClient | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.llm = llm_client or LLMClient(self.settings)

    def ask(
        self,
        question: str,
        history: list[dict[str, str]] | None = None,
    ) -> AssistantResponse:
        """Translate question -> validated SQL -> DuckDB execution -> AI insight."""
        conn = create_duckdb_connection(self.settings)
        try:
            schema_ctx = build_schema_context(conn)
            history_block = ""
            if history:
                recent = history[-3:]
                lines = [
                    f"- Q: {h.get('question', '')}\n  SQL: {h.get('sql', '')}"
                    for h in recent
                ]
                history_block = "\n\nRecent conversation context:\n" + "\n".join(lines)

            prompt = f"{schema_ctx}{history_block}\n\nUser question: {question}"
            raw_sql = self.llm.generate(SQL_SYSTEM_PROMPT, prompt, mode="sql")
            safe_sql = validate_and_sanitize_sql(raw_sql)

            retried = False
            try:
                df = conn.execute(safe_sql).fetchdf()
            except Exception as exc:
                retried = True
                fix_prompt = (
                    f"{schema_ctx}\n\nUser question: {question}\n"
                    f"Previous SQL:\n{safe_sql}\n"
                    f"DuckDB execution error: {exc}\n"
                    "Return corrected DuckDB SQL only."
                )
                fixed_raw = self.llm.generate(SQL_SYSTEM_PROMPT, fix_prompt, mode="sql")
                safe_sql = validate_and_sanitize_sql(fixed_raw)
                df = conn.execute(safe_sql).fetchdf()
        finally:
            conn.close()

        preview_records = df.head(25).to_dict(orient="records")
        insight_prompt = (
            f"Question: {question}\n"
            f"Executed SQL:\n{safe_sql}\n"
            f"Result rows (JSON): {json.dumps(preview_records, default=str)}"
        )
        insight = self.llm.generate(INSIGHT_SYSTEM_PROMPT, insight_prompt, mode="summary")

        return AssistantResponse(
            question=question,
            sql=safe_sql,
            data=df,
            insight=insight,
            provider=self.settings.llm_provider,
            retried=retried,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="GenAI Text-to-SQL Lakehouse Assistant")
    parser.add_argument("question", help="Natural-language analytics question")
    args = parser.parse_args()

    assistant = GenAIAssistant()
    try:
        res = assistant.ask(args.question)
    except SQLValidationError as exc:
        raise SystemExit(f"Blocked unsafe SQL: {exc}") from exc

    print(f"[Provider: {res.provider}]\n")
    print("Generated SQL:")
    print(res.sql)
    print("\nResults:")
    print(res.data.to_string(index=False) if not res.data.empty else "(no rows)")
    print("\nExecutive Insight:")
    print(res.insight)


if __name__ == "__main__":
    main()
