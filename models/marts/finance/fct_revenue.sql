{{
  config(
    materialized = 'table',
    schema = 'finance',
    dist = 'revenue_date',
    sort = 'revenue_date',
    sort_type = 'compound',
    tags = ['finance', 'daily'],
    on_schema_change = 'sync_all_columns'
  )
}}

/*
Fact table: daily and monthly revenue aggregations.

Grain: one row per (revenue_date, event_type, acquisition_channel, currency)

Includes:
- Daily and cumulative revenue
- Average order value (AOV)
- Refund rate
- 7-day rolling revenue (window function)
- Month-over-month (MoM) revenue delta
*/

with order_items as (

  select * from {{ ref('int_order_items') }}

),

daily_revenue as (

  select
    date_trunc('day', order_date)                               as revenue_date,
    date_trunc('month', order_date)                             as revenue_month,
    event_type,
    acquisition_channel,
    currency,
    country_code,

    -- Volume metrics
    count(distinct order_id)                                    as order_count,
    count(distinct customer_id)                                 as unique_customers,
    sum(quantity)                                               as total_units_sold,

    -- Revenue metrics
    sum(line_total)                                             as total_revenue,
    sum(gross_line_total)                                       as gross_revenue,
    sum(discount_amount)                                        as total_discounts,

    -- Order value
    avg(line_total)                                             as avg_line_value,
    sum(line_total) / nullif(count(distinct order_id), 0)       as avg_order_value,

    -- Refund metrics
    sum(case when is_refunded then line_total else 0 end)       as refund_revenue,
    count(case when is_refunded then 1 end)                     as refund_count,
    {{ safe_divide(
        'sum(case when is_refunded then line_total else 0 end)',
        'sum(line_total)'
    ) }}                                                        as refund_rate

  from order_items
  group by 1, 2, 3, 4, 5, 6

),

with_rolling as (

  select
    *,

    -- 7-day rolling revenue (over same event_type + channel)
    sum(total_revenue) over (
      partition by event_type, acquisition_channel, currency
      order by revenue_date
      rows between 6 preceding and current row
    )                                                           as rolling_7d_revenue,

    -- 30-day rolling revenue
    sum(total_revenue) over (
      partition by event_type, acquisition_channel, currency
      order by revenue_date
      rows between 29 preceding and current row
    )                                                           as rolling_30d_revenue,

    -- Daily cumulative revenue (within month)
    sum(total_revenue) over (
      partition by event_type, acquisition_channel, currency, revenue_month
      order by revenue_date
      rows unbounded preceding
    )                                                           as mtd_revenue,

    -- Previous month revenue for MoM calculation
    lag(sum(total_revenue) over (
      partition by event_type, acquisition_channel, currency
      order by revenue_date
    ), 28) over (
      partition by event_type, acquisition_channel, currency
      order by revenue_date
    )                                                           as revenue_28d_ago

  from daily_revenue

),

with_mom as (

  select
    *,
    {{ safe_divide('total_revenue - revenue_28d_ago', 'revenue_28d_ago') }}
      as mom_revenue_delta_pct,

    total_revenue - revenue_28d_ago                             as mom_revenue_delta_abs

  from with_rolling

)

select
  revenue_date,
  revenue_month,
  event_type,
  acquisition_channel,
  currency,
  country_code,
  order_count,
  unique_customers,
  total_units_sold,
  total_revenue,
  gross_revenue,
  total_discounts,
  avg_line_value,
  avg_order_value,
  refund_revenue,
  refund_count,
  refund_rate,
  rolling_7d_revenue,
  rolling_30d_revenue,
  mtd_revenue,
  revenue_28d_ago,
  mom_revenue_delta_pct,
  mom_revenue_delta_abs,
  sysdate                                                       as dbt_updated_at

from with_mom
