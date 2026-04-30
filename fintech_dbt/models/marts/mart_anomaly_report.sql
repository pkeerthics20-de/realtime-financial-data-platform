-- Mart: Anomaly report for alert dashboard

with anomalies as (
    select * from {{ ref('stg_anomalies') }}
),

report as (
    select
        anomaly_type,
        anomaly_severity,
        trade_direction,
        count(*)                                as anomaly_count,
        round(sum(trade_value_usd)::numeric, 2) as total_anomaly_volume_usd,
        round(avg(trade_value_usd)::numeric, 2) as avg_anomaly_value_usd,
        round(max(trade_value_usd)::numeric, 2) as largest_anomaly_usd,
        round(min(price)::numeric, 2)           as min_price,
        round(max(price)::numeric, 2)           as max_price,
        min(trade_timestamp)                    as first_seen,
        max(trade_timestamp)                    as last_seen,
        current_timestamp                       as mart_loaded_at
    from anomalies
    group by anomaly_type, anomaly_severity, trade_direction
)

select * from report
order by total_anomaly_volume_usd desc