# End-to-End Cloud E-Commerce Lakehouse & GenAI Analytics Pipeline

A production-style **Medallion Data Lakehouse (Bronze -> Silver -> Gold)** and **GenAI Text-to-SQL Assistant** built on **PySpark, DuckDB, LocalStack (S3/Lambda/EventBridge), PostgreSQL, and Terraform**—100% runnable locally on macOS via Docker and deployable to the **AWS Free Tier**.

---

## Architecture Overview

| Layer | Purpose | Stack |
|---|---|---|
| **1. Ingestion** | Batch raw CSVs (`orders`, `customers`, `products`) + live FX rates JSON (`api.frankfurter.app`) | Python, AWS Lambda (`src/ingestion/lambda_handler.py`), EventBridge |
| **2. Bronze (Raw)** | Immutable raw files partitioned by `year=YYYY/month=MM/day=DD/` + SHA-256 manifests | LocalStack S3 / Amazon S3 |
| **3. Silver (Cleaned + DQ)** | Schema casting, deduplication, automated Data Quality validation, bad-row quarantine, audit log | PySpark 3.5, Parquet, PostgreSQL |
| **4. Gold (Star Schema)** | `fact_orders`, `dim_customers` (**SCD Type 2**), `dim_products`, `dim_date` | PySpark, Parquet, DuckDB (`httpfs`), Athena DDL |
| **5. Analytics & Audit** | Bronze-to-Gold reconciliation (zero data loss) & CTE/window KPIs | DuckDB SQL (`sql/reconciliation.sql`, `sql/kpi_analytics.sql`) |
| **6. GenAI Assistant** | Natural-language Text-to-SQL with `sqlglot` read-only AST guardrails & insight summaries | Gemini / OpenAI / Ollama / Mock + Streamlit UI |

---

## Four Key Engineering Patterns Implemented

1. **Slowly Changing Dimension (SCD Type 2)** (`src/spark/scd2_customers.py`): Tracks historical changes to customer `address`, `city`, `country`, and `loyalty_tier` via SHA-256 `record_hash`, `effective_start_date`, `effective_end_date`, and `is_current` flags. `fact_orders` performs a point-in-time join (`order_dt >= effective_start_date AND order_dt < effective_end_date`) so revenue attributes reflect the customer's tier at purchase time.
2. **Automated Data Quality & Quarantine** (`src/spark/dq_engine.py`): Validates null keys, positive amounts/quantities, valid currencies, and customer/product referential integrity before Silver writes. Failing records route to `s3://<bucket>/quarantine/<entity>/` with a `quarantine_reason`, and metrics are logged to `audit/dq_audit_log` + PostgreSQL.
3. **Idempotent Incremental Loads**: Silver and `fact_orders` use dynamic partition overwrite (`spark.sql.sources.partitionOverwriteMode=dynamic`), and `update_dim_customers_scd2` rolls back any prior run for the target `batch_date` before applying changes—so re-running any date produces zero duplicate rows.
4. **Standalone Reconciliation SQL** (`sql/reconciliation.sql`): Proves `Bronze Raw == Silver + Quarantine + Dedup Drops`, exact gross revenue conservation between Silver and Gold `fact_orders`, zero overlapping SCD2 date windows, and zero orphan foreign keys.

---

## Quickstart (Local Mac + Docker + LocalStack)

### 1. Configure Environment
```bash
cp .env.example .env
# Optional: set LLM_PROVIDER=gemini (and GEMINI_API_KEY), openai, ollama, or leave as mock
```

### 2. Start LocalStack, PostgreSQL, and App Container
```bash
make up
```

### 3. Run 3-Day Backfill (Demonstrates Clean Baseline, DQ Failures, & SCD2 Updates)
```bash
make run-backfill
```

### 4. Run Bronze-to-Gold Reconciliation
```bash
make reconcile
```

### 5. Use the GenAI Text-to-SQL Assistant
- **Streamlit Web UI**: Open `http://localhost:8501`
- **CLI Mode**:
  ```bash
  make ask QUESTION="Which loyalty tier generated the most USD revenue?"
  ```

---

## Running Automated Tests Locally
```bash
uv run pytest -v tests/
```

---

## Deploying to AWS Free Tier (Terraform)
```bash
cd infra/terraform
terraform init
terraform apply -var="s3_bucket_name=<your-unique-bucket-name>"
```
Then set `STORAGE_BACKEND=aws` and `S3_BUCKET=<your-unique-bucket-name>` in `.env`, and run `sql/athena_ddl.sql` in Amazon Athena.
