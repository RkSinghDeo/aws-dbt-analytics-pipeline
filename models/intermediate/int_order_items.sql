{{
  config(
    materialized = 'ephemeral',
    tags = ['intermediate', 'orders']
  )
}}

/*
Intermediate model: joins stg_orders with stg_order_items to produce
a fully enriched order-line-item grain with computed revenue measures.

This is an ephemeral model — it is inlined as a CTE into downstream
mart queries and never materialised as a table.
*/

with orders as (

  select * from {{ ref('stg_orders') }}

),

order_items as (

  select
    order_item_id::varchar(64)                                      as order_item_id,
    {{ dbt_utils.generate_surrogate_key(['order_item_id']) }}       as order_item_key,
    order_id::varchar(64)                                           as order_id,
    product_id::varchar(64)                                         as product_id,
    lower(trim(product_name))                                       as product_name,
    lower(trim(product_category))                                   as product_category,
    coalesce(quantity::integer, 0)                                  as quantity,
    coalesce(unit_price::decimal(18, 4), 0.0)                       as unit_price,
    coalesce(discount_amount::decimal(18, 4), 0.0)                  as discount_amount,
    lower(trim(item_status))                                        as item_status
  from {{ source('raw', 'order_items') }}

),

joined as (

  select
    -- Keys
    oi.order_item_key,
    oi.order_item_id,
    oi.order_id,
    o.order_key,
    o.customer_id,
    oi.product_id,

    -- Product details
    oi.product_name,
    oi.product_category,
    oi.item_status,

    -- Order context
    o.order_status,
    o.event_type,
    o.order_date,
    o.order_created_at,
    o.acquisition_channel,
    o.country_code,
    o.currency,

    -- Measures
    oi.quantity,
    oi.unit_price,
    oi.discount_amount,

    -- Computed revenue metrics
    (oi.quantity * oi.unit_price)                                   as gross_line_total,
    (oi.quantity * oi.unit_price) - oi.discount_amount              as line_total,
    oi.discount_amount / nullif(oi.quantity * oi.unit_price, 0)     as discount_rate,

    -- Flags
    case
      when lower(oi.item_status) = 'refunded' then true
      else false
    end                                                             as is_refunded,
    case
      when oi.discount_amount > 0 then true
      else false
    end                                                             as has_discount

  from order_items oi
  inner join orders o
    on oi.order_id = o.order_id

)

select * from joined
