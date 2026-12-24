{{
  config(
    materialized = 'table',
    schema = 'operations',
    tags = ['operations', 'daily'],
    sort = 'health_date',
    dist = 'source_name'
  )
}}

/*
Operational fact table: data pipeline health metrics.

Grain: one row per (health_date, source_name)

Tracks:
- Daily record counts per source
- Null rates by key column
- Data freshness (hours since last load)
- Anomaly flags (record count deviations)
*/

with orders_stats as (

  select
    date_trunc('day', loaded_at)                            as health_date,
    'orders'                                                as source_name,
    count(*)                                                as record_count,

    -- Null rates on key columns
    {{ safe_divide(
        'sum(case when order_id is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_order_id,

    {{ safe_divide(
        'sum(case when customer_id is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_customer_id,

    {{ safe_divide(
        'sum(case when amount is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_amount,

    {{ safe_divide(
        'sum(case when order_status is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_status,

    max(loaded_at)                                          as last_loaded_at,
    min(loaded_at)                                          as first_loaded_at

  from {{ ref('stg_orders') }}
  group by 1, 2

),

customers_stats as (

  select
    date_trunc('day', loaded_at)                            as health_date,
    'customers'                                             as source_name,
    count(*)                                                as record_count,

    {{ safe_divide(
        'sum(case when customer_id is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_order_id,   -- mapped as pk col

    {{ safe_divide(
        'sum(case when email is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_customer_id, -- mapped as email

    {{ safe_divide(
        'sum(case when lifetime_revenue is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_amount,

    {{ safe_divide(
        'sum(case when customer_segment is null then 1 else 0 end)',
        'count(*)'
    ) }}                                                    as null_rate_status,

    max(loaded_at)                                          as last_loaded_at,
    min(loaded_at)                                          as first_loaded_at

  from {{ ref('stg_customers') }}
  group by 1, 2

),

combined as (

  select * from orders_stats
  union all
  select * from customers_stats

),

with_freshness as (

  select
    *,
    {{ dbt.datediff('last_loaded_at', dbt.current_timestamp(), 'hour') }}
                                                            as hours_since_last_load,

    -- 7-day average record count for anomaly detection
    avg(record_count) over (
      partition by source_name
      order by health_date
      rows between 6 preceding and 1 preceding
    )                                                       as avg_7d_record_count,

    -- Previous day count for day-over-day comparison
    lag(record_count, 1) over (
      partition by source_name
      order by health_date
    )                                                       as prev_day_record_count

  from combined

),

with_flags as (

  select
    *,

    -- Freshness flag
    case
      when hours_since_last_load > {{ var('max_freshness_hours', 26) }}
        then 'stale'
      when hours_since_last_load > 12
        then 'warning'
      else 'fresh'
    end                                                     as freshness_status,

    -- Volume anomaly: >50% drop from 7d average
    case
      when avg_7d_record_count is not null
        and record_count < avg_7d_record_count * 0.5
        then true
      else false
    end                                                     as is_volume_anomaly,

    -- Day-over-day delta
    {{ safe_divide(
        'record_count - prev_day_record_count',
        'nullif(prev_day_record_count, 0)'
    ) }}                                                    as dod_record_delta_pct,

    -- Overall health score (0-100)
    greatest(0,
      100
      - (case when hours_since_last_load > 26 then 30
              when hours_since_last_load > 12 then 10
              else 0 end)
      - (case when null_rate_order_id > 0.01 then 20 else 0 end)
      - (case when null_rate_customer_id > 0.01 then 20 else 0 end)
      - (case when null_rate_amount > 0.05 then 15 else 0 end)
      - (case when record_count < {{ var('min_daily_records', 1000) }} then 25 else 0 end)
    )                                                       as pipeline_health_score

  from with_freshness

)

select
  health_date,
  source_name,
  record_count,
  null_rate_order_id,
  null_rate_customer_id,
  null_rate_amount,
  null_rate_status,
  last_loaded_at,
  first_loaded_at,
  hours_since_last_load,
  avg_7d_record_count,
  prev_day_record_count,
  freshness_status,
  is_volume_anomaly,
  dod_record_delta_pct,
  pipeline_health_score,
  {{ dbt.current_timestamp() }}                             as dbt_updated_at

from with_flags
