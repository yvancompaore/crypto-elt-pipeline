"""
Quick test script to verify the extraction works.
Run with: uv run python scripts/test_extract.py
"""
import duckdb
from pipeline.extract import extract_and_load

print("=== Starting extraction test ===\n")

# Run extraction
extract_and_load()

# Check what landed in DuckDB
print("\n=== Checking DuckDB content ===\n")

conn = duckdb.connect("./database/crypto.duckdb")

# List all tables
tables = conn.execute("SHOW ALL TABLES").fetchdf()
print("Tables created:")
print(tables[["schema", "name"]])

# Show first rows of raw data
print("\nFirst 5 rows of raw data:")
df = conn.execute("SELECT * FROM raw.coin_market_chart LIMIT 5").fetchdf()
print(df)

# Show row count
count = conn.execute("SELECT COUNT(*) FROM raw.coin_market_chart").fetchone()[0]
print(f"\nTotal rows extracted: {count}")

conn.close()
print("\n=== Test complete ===")
