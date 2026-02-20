-- Daily candlestick (OHLC) model
-- Aggregates hourly prices into daily open/high/low/close per coin
--
-- Incremental strategy: on each run, only reprocess days that have
-- new data (price_timestamp >= last processed day).
-- This makes the pipeline efficient even with months of data.

{{
    config(
        materialized='incremental',
        unique_key=['date_day', 'coin_id'],
        incremental_strategy='delete+insert',
    )
}}

with prices as (
    select
        date_trunc('day', price_timestamp)  as date_day,
        coin_id,
        vs_currency,
        price,
        price_timestamp,

        -- Rank prices within each day: 1 = first (open), 1 = last (close)
        row_number() over (
            partition by date_trunc('day', price_timestamp), coin_id
            order by price_timestamp asc
        ) as rn_open,

        row_number() over (
            partition by date_trunc('day', price_timestamp), coin_id
            order by price_timestamp desc
        ) as rn_close

    from {{ ref('stg_crypto_prices') }}

    -- Incremental filter: only process new or updated days
    {% if is_incremental() %}
    where price_timestamp >= (
        select coalesce(max(date_day), '1970-01-01'::date)
        from {{ this }}
    )
    {% endif %}
),

open_close as (
    select
        date_day,
        coin_id,
        max(case when rn_open  = 1 then price end) as open_price,
        max(case when rn_close = 1 then price end) as close_price
    from prices
    group by date_day, coin_id
),

aggregates as (
    select
        date_day,
        coin_id,
        vs_currency,
        min(price)   as low_price,
        max(price)   as high_price,
        count(*)     as data_points
    from prices
    group by date_day, coin_id, vs_currency
)

select
    a.date_day,
    a.coin_id,
    a.vs_currency,
    oc.open_price,
    a.high_price,
    a.low_price,
    oc.close_price,
    a.data_points,
    current_timestamp as updated_at

from aggregates     a
join open_close     oc
    on a.date_day = oc.date_day
    and a.coin_id = oc.coin_id
