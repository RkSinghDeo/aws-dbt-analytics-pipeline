{{
  config(
    materialized = 'view',
    schema = 'staging',
    tags = ['staging', 'orders'],
    on_schema_change = 'sync_all_columns'
  )
}}

with source as (

  select * from {{ source('raw', 'orders') }}

),

renamed as (

  select
    -- Primary key
    {{ dbt_utils.generate_surrogate_key(['order_id']) }} as order_key,
    order_id::varchar(64)                                as order_id,

    -- Foreign keys
    customer_id::varchar(64)                             as customer_id,
    product_id::varchar(64)                              as product_id,

    -- Dimensions
    lower(trim(order_status))                            as order_status,
    lower(trim(event_type))                              as event_type,
    upper(coalesce(currency, 'USD'))                     as currency,
    lower(trim(channel))                                 as acquisition_channel,
    lower(trim(country_code))                            as country_code,

    -- Measures (safe cast with null fallback)
    case
      when amount ~ '^[0-9]+(\.[0-9]+)?$' then amount::decimal(18, 4)
      else null
    end                                                   as amount,
    case
      when quantity ~ '^[0-9]+$' then quantity::integer
      else null
    end                                                   as quantity,
    case
      when unit_price ~ '^[0-9]+(\.[0-9]+)?$' then unit_price::decimal(18, 4)
      else null
    end                                                   as unit_price,

    -- Dates and timestamps
    created_at::timestamp                                 as order_created_at,
    updated_at::timestamp                                 as order_updated_at,
    nullif(shipped_at, '')::timestamp                     as shipped_at,
    nullif(delivered_at, '')::timestamp                   as delivered_at,
    nullif(cancelled_at, '')::timestamp                   as cancelled_at,
    date_trunc('day', created_at::timestamp)              as order_date,

    -- Metadata. loaded_at is when the row landed in raw, not when this view
    -- is queried, so fct_pipeline_health can measure real freshness.
    loaded_at::timestamp                                  as loaded_at,
    '{{ invocation_id }}'                                 as dbt_invocation_id

  from source

),

validated as (

  select *
  from renamed
  where
    order_id is not null
    and customer_id is not null
    and amount > 0

)

select * from validated
