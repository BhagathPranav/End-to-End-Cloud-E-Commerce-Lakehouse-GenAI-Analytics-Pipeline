.PHONY: help up down logs ingest run-pipeline run-backfill reconcile ui ask test clean

DATE ?= 2026-01-01
QUESTION ?= Which customer tier generated the most USD revenue?

help:
	@echo "E-Commerce Lakehouse & GenAI Pipeline Targets:"
	@echo "  make up            - Start LocalStack, Postgres, and App containers"
	@echo "  make down          - Stop containers and clean volumes"
	@echo "  make ingest        - Run ingestion for DATE=$(DATE)"
	@echo "  make run-pipeline  - Run Bronze -> Silver -> Gold ETL for DATE=$(DATE)"
	@echo "  make run-backfill  - Run 3-day demo backfill (2026-01-01..2026-01-03)"
	@echo "  make reconcile     - Run Bronze-to-Gold reconciliation SQL checks"
	@echo "  make ui            - Open/check Streamlit GenAI UI on http://localhost:8501"
	@echo "  make ask           - Ask GenAI CLI (QUESTION='...')"
	@echo "  make test          - Run pytest suite"

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f

ingest:
	docker compose exec app python -m src.pipeline.run_pipeline --date $(DATE) --stage ingest

run-pipeline:
	docker compose exec app python -m src.pipeline.run_pipeline --date $(DATE)

run-backfill:
	docker compose exec app python -m src.pipeline.run_pipeline --start-date 2026-01-01 --end-date 2026-01-03

reconcile:
	docker compose exec app python -m src.warehouse.run_reconciliation

ui:
	@echo "Streamlit GenAI Dashboard available at http://localhost:8501"

ask:
	docker compose exec app python -m src.genai.assistant "$(QUESTION)"

test:
	uv run pytest -v tests/

clean:
	rm -rf data/ .pytest_cache/ __pycache__/
