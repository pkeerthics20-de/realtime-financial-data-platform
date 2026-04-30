-- Mart: Complete price summary for dashboard

with ohlcv as (
    select * from {{ ref('stg_ohlcv') }}
),

-- get first and last candle separately using subqueries
session_open as (
    select symbol, open_price as session_open
    from ohlcv
    where candle_open_time = (select min(candle_open_time) from ohlcv)
),

session_close as (
    select symbol, close_price as session_close
    from ohlcv
    where candle_open_time = (select max(candle_open_time) from ohlcv)
),

aggregated as (
    select
        o.symbol,
        count(*)                                    as total_candles,
        min(o.candle_open_time)                     as session_start,
        max(o.candle_close_time)                    as session_end,
        max(o.high_price)                           as session_high,
        min(o.low_price)                            as session_low,
        round(sum(o.volume_usd)::numeric, 2)        as total_volume_usd,
        round(sum(o.volume_btc)::numeric, 6)        as total_volume_btc,
        round(avg(o.buy_pressure_pct)::numeric, 2)  as avg_buy_pressure,
        sum(o.trade_count)                          as total_trades,
        sum(o.large_trade_count)                    as total_large_trades,
        count(case when o.candle_direction = 'BULLISH' then 1 end) as bullish_candles,
        count(case when o.candle_direction = 'BEARISH' then 1 end) as bearish_candles,
        round(avg(o.candle_range_usd)::numeric, 2)  as avg_candle_range,
        round(max(o.candle_range_usd)::numeric, 2)  as max_candle_range,
        current_timestamp                           as mart_loaded_at
    from ohlcv o
    group by o.symbol
)

select
    a.symbol,
    a.total_candles,
    a.session_start,
    a.session_end,
    so.session_open,
    a.session_high,
    a.session_low,
    sc.session_close,
    round((sc.session_close - so.session_open)::numeric, 2)     as session_price_change,
    round(
        ((sc.session_close - so.session_open)
        / nullif(so.session_open, 0) * 100)::numeric, 4
    )                                                           as session_pct_change,
    a.total_volume_usd,
    a.total_volume_btc,
    a.avg_buy_pressure,
    a.total_trades,
    a.total_large_trades,
    a.bullish_candles,
    a.bearish_candles,
    a.avg_candle_range,
    a.max_candle_range,
    a.mart_loaded_at
from aggregated a
left join session_open so  on a.symbol = so.symbol
left join session_close sc on a.symbol = sc.symbol