-- Staging: Trade anomalies flagged in Gold layer

with source as (
    select * from public.gold_trade_anomalies
),

renamed as (
    select
        trade_id,
        symbol,
        trade_timestamp,
        price,
        quantity,
        trade_value_usd,
        trade_direction,
        anomaly_type,
        is_price_anomaly,
        is_value_anomaly,

        -- severity classification based on trade value
        case
            when trade_value_usd >= 100000 then 'CRITICAL'
            when trade_value_usd >= 50000  then 'HIGH'
            when trade_value_usd >= 10000  then 'MEDIUM'
            else 'LOW'
        end as anomaly_severity,

        gold_loaded_at
    from source
)

select * from renamed
order by trade_timestamp