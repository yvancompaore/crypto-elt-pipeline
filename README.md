# Crypto ELT Pipeline

ELT pipeline that extracts Bitcoin hourly prices from CoinGecko, loads them into DuckDB, and transforms them into daily OHLC candlesticks using dbt — orchestrated with Prefect.

```
CoinGecko API  →  DuckDB (raw)  →  dbt (staging + marts)  →  chart
```

**Stack:** Python · DuckDB · dbt · Prefect 3 · UV

> **Note on PyAirbyte**: the connector `source-coingecko-coins` v4.3.2 is incompatible with `airbyte-cdk >= 6.x`. The extraction follows the same ELT pattern using `requests` + `duckdb` directly. See [pipeline/extract.py](pipeline/extract.py).

---

## Quick start

```bash
cp .env.example .env
make install
make run        # extract → dbt run → dbt test → chart opens in browser
```

## Configuration

```env
COIN_ID=bitcoin        # e.g. ethereum
VS_CURRENCY=usd
DAYS=7                 # 1, 7, 14, 30, 90...
DUCKDB_PATH=./database/crypto.duckdb
```

## Commands

| Command | Description |
|---------|-------------|
| `make install` | Install dependencies |
| `make run` | Full pipeline |
| `make transform` | dbt only |
| `make test-dbt` | dbt tests only |
| `make visualize` | Open chart |
| `make clean` | Remove artifacts |

## Design decisions

- **Idempotency**: `DELETE` before each insert + dbt `delete+insert` incremental strategy — safe to re-run
- **Data quality**: 11 `not_null` tests across all model columns
- **Scheduling**: daily cron at midnight UTC via `flow.serve`
