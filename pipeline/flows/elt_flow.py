"""
ELT Pipeline Orchestration with Prefect

Flow structure:
    extract_and_load  →  dbt_run  →  dbt_test  →  visualize
         ↓                  ↓            ↓              ↓
    CoinGecko API       staging +     data quality   OHLC chart
    → DuckDB raw      candlesticks    checks         in browser

Schedule: daily at midnight UTC
"""
import logging
import subprocess
from pathlib import Path

from prefect import flow, task
from pipeline.extract import extract_and_load as _extract_and_load
from pipeline.config import COIN_ID, VS_CURRENCY, DAYS, DUCKDB_PATH

logger = logging.getLogger(__name__)

# Absolute path to the dbt project
DBT_PROJECT_DIR = str(Path(__file__).parent.parent.parent / "dbt")


# ── Tasks ────────────────────────────────────────────────────────────────────

@task(
    name="extract-and-load",
    description="Extract prices from CoinGecko and load into DuckDB",
    retries=3,
    retry_delay_seconds=60,
)
def extract_and_load_task(
    coin_id: str,
    vs_currency: str,
    days: str,
    db_path: str,
) -> None:
    _extract_and_load(
        coin_id=coin_id,
        vs_currency=vs_currency,
        days=days,
        db_path=db_path,
    )


@task(
    name="dbt-run",
    description="Run dbt models to transform raw data into candlesticks",
)
def dbt_run_task(db_path: str) -> None:
    result = subprocess.run(
        [
            "dbt", "run",
            "--project-dir", DBT_PROJECT_DIR,
            "--profiles-dir", DBT_PROJECT_DIR,
        ],
        capture_output=True,
        text=True,
        env={**__import__("os").environ, "DUCKDB_PATH": db_path},
    )
    print(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(f"dbt run failed:\n{result.stderr}")


@task(
    name="dbt-test",
    description="Run dbt data quality tests",
)
def dbt_test_task(db_path: str) -> None:
    result = subprocess.run(
        [
            "dbt", "test",
            "--project-dir", DBT_PROJECT_DIR,
            "--profiles-dir", DBT_PROJECT_DIR,
        ],
        capture_output=True,
        text=True,
        env={**__import__("os").environ, "DUCKDB_PATH": db_path},
    )
    print(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(f"dbt test failed:\n{result.stderr}")


@task(
    name="visualize",
    description="Generate and open the OHLC candlestick chart",
)
def visualize_task(db_path: str) -> None:
    from scripts.visualize import load_candlesticks, plot_candlesticks
    df = load_candlesticks(db_path)
    plot_candlesticks(df)


# ── Flow ─────────────────────────────────────────────────────────────────────

@flow(
    name="crypto-elt-pipeline",
    description="Daily ELT pipeline: CoinGecko → DuckDB → dbt candlesticks",
    log_prints=True,
)
def crypto_elt_flow(
    coin_id: str = COIN_ID,
    vs_currency: str = VS_CURRENCY,
    days: str = DAYS,
    db_path: str = DUCKDB_PATH,
) -> None:
    """
    Main ELT flow. Can be triggered manually or run on schedule.

    Args:
        coin_id:     Cryptocurrency to track (default: bitcoin)
        vs_currency: Target currency (default: usd)
        days:        Days of history to extract (default: 7)
        db_path:     Path to DuckDB database file
    """
    # Step 1: Extract from CoinGecko → Load into DuckDB (idempotent)
    extract_and_load_task(
        coin_id=coin_id,
        vs_currency=vs_currency,
        days=days,
        db_path=db_path,
    )

    # Step 2: Transform raw data → candlesticks (incremental)
    dbt_run_task(db_path=db_path)

    # Step 3: Validate data quality
    dbt_test_task(db_path=db_path)

    # Step 4: Visualize candlestick chart
    visualize_task(db_path=db_path)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # When run directly: serve the flow with a daily schedule
    # Prefect worker will pick it up from the server
    crypto_elt_flow.serve(
        name="crypto-elt-daily",
        cron="0 0 * * *",  # every day at midnight UTC
        parameters={
            "coin_id": COIN_ID,
            "vs_currency": VS_CURRENCY,
            "days": DAYS,
            "db_path": DUCKDB_PATH,
        },
    )
