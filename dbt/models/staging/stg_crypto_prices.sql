-- Staging model: clean and type the raw CoinGecko data
-- Converts timestamp_ms → proper timestamp
-- One row per hourly price point per coin

with source as (
    select * from {{ source('raw', 'coin_market_chart') }}
),

cleaned as (
    select
        -- Convert unix milliseconds to UTC timestamp
        to_timestamp(timestamp_ms / 1000.0) as price_timestamp,

        price,
        market_cap,
        total_volume,
        coin_id,
        vs_currency,
        extracted_at

    from source
)

select * from cleaned
