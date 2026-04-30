-- Mart: Institutional flow intelligence
-- The premium insight layer of this platform

with inst as (
    select * from {{ ref('stg_institutional') }}
),

flow_summary as (
    select
        symbol,
        window_start,
        window_end,
        large_trade_count,
        institutional_volume_usd,
        institutional_buy_volume,
        institutional_sell_volume,
        net_flow_usd,
        buy_dominance_pct,
        institutional_sentiment,
        avg_price,

        -- running cumulative net flow
        -- shows overall institutional direction over time
        round(sum(net_flow_usd) over (
            partition by symbol
            order by window_start
            rows between unbounded preceding and current row
        )::numeric, 2)                      as cumulative_net_flow_usd,

        -- label the market phase based on sentiment sequence
        case
            when institutional_sentiment = 'ACCUMULATING'
             and lag(institutional_sentiment) over (
                 partition by symbol order by window_start
             ) = 'ACCUMULATING'
            then 'STRONG_ACCUMULATION'
            when institutional_sentiment = 'DISTRIBUTING'
             and lag(institutional_sentiment) over (
                 partition by symbol order by window_start
             ) = 'DISTRIBUTING'
            then 'STRONG_DISTRIBUTION'
            else institutional_sentiment
        end                                 as market_phase,

        current_timestamp                   as mart_loaded_at
    from inst
)

select * from flow_summary
order by window_start