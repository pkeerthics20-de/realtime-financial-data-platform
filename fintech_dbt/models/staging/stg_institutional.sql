-- Staging: Institutional flow (large trade patterns)

with source as (
    select * from public.gold_institutional_flow
),

renamed as (
    select
        symbol,
        window_start,
        window_end,
        large_trade_count,
        institutional_volume_usd,
        avg_price,
        institutional_buy_volume,
        institutional_sell_volume,
        institutional_sentiment,

        -- net flow: positive = net buying, negative = net selling
        round(
            (institutional_buy_volume - institutional_sell_volume)::numeric,
            2
        )                               as net_flow_usd,

        -- buy dominance percentage
        round(
            (institutional_buy_volume / nullif(institutional_volume_usd, 0) * 100)::numeric,
            2
        )                               as buy_dominance_pct,

        gold_loaded_at
    from source
)

select * from renamed
order by window_start