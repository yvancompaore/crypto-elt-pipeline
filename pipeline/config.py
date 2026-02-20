import os
from dotenv import load_dotenv

load_dotenv()

COIN_ID = os.getenv("COIN_ID", "bitcoin")
VS_CURRENCY = os.getenv("VS_CURRENCY", "usd")
DAYS = os.getenv("DAYS", "7")  # must be one of: 1, 7, 14, 30, 90, 180, 365, max
DUCKDB_PATH = os.getenv("DUCKDB_PATH", "./database/crypto.duckdb")
