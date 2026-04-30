-- Staging: OHLCV 1-minute candles
-- Reads from Gold table loaded by PySpark
-- Cleans column types and adds business-friendly aliases

with source as (
    select * from public.gold_ohlcv_1min
),

renamed as (
    select
        symbol,
        candle_open                         as candle_open_time,
        candle_close                        as candle_close_time,
        open                                as open_price,
        high                                as high_price,
        low                                 as low_price,
        close                               as close_price,
        candle_direction,
        candle_range_usd,
        volume_btc,
        volume_usd,
        trade_count,
        buy_count,
        sell_count,
        buy_pressure_pct,
        large_trade_count,

        -- derived: candle body size (difference between open and close)
        round(abs(close - open)::numeric, 2)    as candle_body_usd,

        -- derived: is this a high volume candle (above average)?
        case
            when volume_usd > avg(volume_usd) over ()
            then true else false
        end                                     as is_high_volume_candle,

        gold_loaded_at
    from source
)

select * from renamed
order by candle_open_time