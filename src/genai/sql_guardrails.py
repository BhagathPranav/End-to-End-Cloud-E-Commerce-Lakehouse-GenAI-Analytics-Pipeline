"""AST-based read-only SQL guardrails using sqlglot."""

from __future__ import annotations

import re
from collections.abc import Iterable

import sqlglot
from sqlglot import exp

ALLOWED_TABLES = {
    "fact_orders",
    "dim_customers",
    "dim_products",
    "dim_date",
    "dq_audit_log",
    "quarantine_orders",
    "silver_orders",
    "bronze_orders",
}

FORBIDDEN_FUNC_NAMES = {
    "read_csv",
    "read_csv_auto",
    "read_parquet",
    "read_json",
    "read_json_auto",
    "read_text",
    "glob",
    "getenv",
    "duckdb_secrets",
    "http_get",
    "system",
    "copy_to",
}

FORBIDDEN_NODE_TYPES = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Drop,
    exp.Create,
    exp.Alter,
    exp.Command,
    exp.Attach,
    exp.Detach,
    exp.Pragma,
    exp.Set,
    exp.Use,
    exp.Commit,
    exp.Rollback,
)


class SQLValidationError(ValueError):
    """Raised when generated SQL violates read-only or allowlist policies."""


def extract_sql_text(raw_text: str) -> str:
    """Strip markdown code fences and surrounding prose if present."""
    cleaned = raw_text.strip()
    fence_match = re.search(r"```(?:sql)?\s*(.*?)```", cleaned, flags=re.IGNORECASE | re.DOTALL)
    if fence_match:
        cleaned = fence_match.group(1).strip()
    return cleaned.rstrip(";").strip()


def validate_and_sanitize_sql(
    raw_sql: str,
    allowed_tables: Iterable[str] = ALLOWED_TABLES,
    default_limit: int = 100,
) -> str:
    """Validate that SQL is a single read-only SELECT/CTE query over allowed views."""
    sql_text = extract_sql_text(raw_sql)
    if not sql_text:
        raise SQLValidationError("Empty SQL query.")

    try:
        statements = sqlglot.parse(sql_text, read="duckdb")
    except sqlglot.errors.ParseError as exc:
        raise SQLValidationError(f"SQL syntax error: {exc}") from exc

    statements = [s for s in statements if s is not None]
    if len(statements) != 1:
        raise SQLValidationError("Only a single SQL statement is permitted.")

    tree = statements[0]
    if not isinstance(tree, (exp.Select, exp.Union)):
        raise SQLValidationError(
            f"Only SELECT/WITH queries are permitted; got {type(tree).__name__}."
        )

    for node in tree.walk():
        if isinstance(node, FORBIDDEN_NODE_TYPES):
            raise SQLValidationError(f"Forbidden SQL operation: {type(node).__name__}.")
        if isinstance(node, exp.Anonymous) and node.name.lower() in FORBIDDEN_FUNC_NAMES:
            raise SQLValidationError(f"Forbidden SQL function: {node.name}.")
        if isinstance(node, exp.Func):
            func_name = node.sql_name().lower() if hasattr(node, "sql_name") else ""
            if func_name in FORBIDDEN_FUNC_NAMES:
                raise SQLValidationError(f"Forbidden SQL function: {func_name}.")

    # Collect CTE aliases so they are not flagged as unknown tables
    cte_names = {
        cte.alias_or_name.lower()
        for cte in tree.find_all(exp.CTE)
        if cte.alias_or_name
    }
    allowed_lower = {t.lower() for t in allowed_tables}

    for tbl in tree.find_all(exp.Table):
        name = tbl.name.lower()
        if not name:
            continue
        if name not in allowed_lower and name not in cte_names:
            raise SQLValidationError(
                f"Access to table '{tbl.name}' is not allowed. Permitted tables: {sorted(allowed_lower)}"
            )

    # Enforce outer LIMIT cap
    if isinstance(tree, exp.Select) and tree.args.get("limit") is None or isinstance(tree, exp.Union) and tree.args.get("limit") is None:
        tree = tree.limit(default_limit)

    return tree.sql(dialect="duckdb")
