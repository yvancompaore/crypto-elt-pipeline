"""
Candlestick chart visualization

Reads daily_candlesticks from DuckDB and renders an interactive
OHLC chart using Plotly. Saves an HTML file and opens it in the browser.

Usage:
    uv run python scripts/visualize.py
    make visualize
"""
import sys
import webbrowser
from pathlib import Path

import duckdb
import pandas as pd
import plotly.graph_objects as go

# Allow running from project root without installing the package
sys.path.insert(0, str(Path(__file__).parent.parent))
from pipeline.config import DUCKDB_PATH  # noqa: E402

OUTPUT_PATH = Path("database/candlesticks.html")


def load_candlesticks(db_path: str) -> pd.DataFrame:
    conn = duckdb.connect(db_path, read_only=True)
    df = conn.execute(
        """
        SELECT date_day, coin_id, open_price, high_price, low_price, close_price, data_points
        FROM main.daily_candlesticks
        ORDER BY date_day ASC
        """
    ).df()
    conn.close()
    return df


def plot_candlesticks(df: pd.DataFrame) -> None:
    if df.empty:
        print("No data found in daily_candlesticks. Run the pipeline first: make run")
        sys.exit(1)

    coins = df["coin_id"].unique()

    for coin in coins:
        data = df[df["coin_id"] == coin]

        fig = go.Figure(
            data=[
                go.Candlestick(
                    x=data["date_day"],
                    open=data["open_price"],
                    high=data["high_price"],
                    low=data["low_price"],
                    close=data["close_price"],
                    name=coin.capitalize(),
                    increasing_line_color="#26a69a",
                    decreasing_line_color="#ef5350",
                )
            ]
        )

        fig.update_layout(
            title=f"{coin.capitalize()} — Daily Candlestick Chart",
            xaxis_title="Date",
            yaxis_title="Price (USD)",
            xaxis_rangeslider_visible=False,
            template="plotly_dark",
            height=600,
            hovermode="x unified",
            annotations=[
                dict(
                    text=f"Data points per day: {int(data['data_points'].mean())} avg",
                    xref="paper",
                    yref="paper",
                    x=0.01,
                    y=0.99,
                    showarrow=False,
                    font=dict(size=11, color="gray"),
                )
            ],
        )

        OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        fig.write_html(str(OUTPUT_PATH))
        print(f"Chart saved to {OUTPUT_PATH}")

        webbrowser.open(f"file://{OUTPUT_PATH.resolve()}")


if __name__ == "__main__":
    print(f"Loading candlestick data from {DUCKDB_PATH}...")
    df = load_candlesticks(DUCKDB_PATH)
    print(f"Loaded {len(df)} rows for coins: {', '.join(df['coin_id'].unique())}")
    plot_candlesticks(df)
