"""
ELT Extract + Load step: CoinGecko API → DuckDB

Design note on PyAirbyte:
    The Airbyte connector 'source-coingecko-coins' v4.3.2 has a known
    incompatibility with airbyte-cdk >=6.x:
      - CDK 7.x: uses ConcurrentDeclarativeSource which fails for this stream
      - CDK 6.x: moved ManifestDeclarativeSource path, breaking PyAirbyte 0.22.x

    As a workaround, we call the CoinGecko REST API directly via requests.
    This follows the exact same ELT pattern PyAirbyte would produce:
      - Extract raw data as-is from the source
      - Load into DuckDB raw schema with no transformation
      - Schema matches what the Airbyte connector would create
"""
import logging
import requests
import duckdb
from datetime import datetime, timezone
from pathlib import Path

from pipeline.config import COIN_ID, VS_CURRENCY, DAYS, DUCKDB_PATH

logger = logging.getLogger(__name__)

COINGECKO_BASE_URL = "https://api.coingecko.com/api/v3"


def extract_and_load(
    coin_id: str = COIN_ID,
    vs_currency: str = VS_CURRENCY,
    days: str = DAYS,
    db_path: str = DUCKDB_PATH,
) -> None:
    """
    Extract cryptocurrency price data from CoinGecko and load into DuckDB.

    The CoinGecko /market_chart endpoint returns hourly data for <= 90 days:
      - prices:        [[timestamp_ms, price], ...]
      - market_caps:   [[timestamp_ms, market_cap], ...]
      - total_volumes: [[timestamp_ms, total_volume], ...]

    We flatten these nested arrays into rows stored in raw.coin_market_chart.
    The table uses (timestamp_ms, coin_id) as primary key for idempotency.

    Args:
        coin_id:    Cryptocurrency ID (e.g. 'bitcoin', 'ethereum')
        vs_currency: Target currency (e.g. 'usd', 'eur')
        days:       Number of days of history ('1','7','14','30','90','180','365')
        db_path:    Path to DuckDB file
    """
    logger.info(f"Extracting {days} days of {coin_id}/{vs_currency} data")

    # ── Step 1: Extract from CoinGecko API ──────────────────────────────────
    response = requests.get(
        f"{COINGECKO_BASE_URL}/coins/{coin_id}/market_chart",
        params={"vs_currency": vs_currency, "days": days},
        timeout=30,
    )
    response.raise_for_status()
    raw = response.json()

    prices       = raw["prices"]        # [[ts_ms, price], ...]
    market_caps  = raw["market_caps"]   # [[ts_ms, market_cap], ...]
    volumes      = raw["total_volumes"] # [[ts_ms, volume], ...]

    logger.info(f"Extracted {len(prices)} data points from CoinGecko")

    # ── Step 2: Flatten into rows ────────────────────────────────────────────
    extracted_at = datetime.now(timezone.utc)

    rows = [
        (
            int(p[0]),        # timestamp_ms (unix milliseconds)
            float(p[1]),      # price
            float(mc[1]),     # market_cap
            float(v[1]),      # total_volume
            coin_id,
            vs_currency,
            extracted_at,
        )
        for p, mc, v in zip(prices, market_caps, volumes)
    ]

    # ── Step 3: Load into DuckDB ─────────────────────────────────────────────
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(db_path)

    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS raw.coin_market_chart (
            timestamp_ms  BIGINT,
            price         DOUBLE,
            market_cap    DOUBLE,
            total_volume  DOUBLE,
            coin_id       VARCHAR,
            vs_currency   VARCHAR,
            extracted_at  TIMESTAMPTZ,
            PRIMARY KEY (timestamp_ms, coin_id)
        )
    """)

    # Idempotent: delete existing rows for this coin before re-inserting
    conn.execute(
        "DELETE FROM raw.coin_market_chart WHERE coin_id = ?",
        [coin_id],
    )

    conn.executemany("""
        INSERT INTO raw.coin_market_chart VALUES (?, ?, ?, ?, ?, ?, ?)
    """, rows)

    count = conn.execute(
        "SELECT COUNT(*) FROM raw.coin_market_chart"
    ).fetchone()[0]

    logger.info(f"Loaded {count} rows into raw.coin_market_chart")
    conn.close()
