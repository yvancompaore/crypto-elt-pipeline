.PHONY: install run transform test-dbt lint visualize clean

# Install dependencies with UV
install:
	uv sync

# Run the full pipeline locally (extract → dbt run → dbt test)
run:
	PREFECT_API_URL= uv run python -c "from pipeline.flows.elt_flow import crypto_elt_flow; crypto_elt_flow()"

# Run dbt models only
transform:
	uv run dbt run --project-dir dbt --profiles-dir dbt

# Run dbt data quality tests only
test-dbt:
	uv run dbt test --project-dir dbt --profiles-dir dbt

# Lint Python code
lint:
	uv run ruff check pipeline/

# Open interactive candlestick chart
visualize:
	uv run python scripts/visualize.py

# Clean generated files
clean:
	rm -rf dbt/target dbt/dbt_packages dbt/logs
	rm -f database/*.duckdb database/*.duckdb.wal
