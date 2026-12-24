{{
  config(
    materialized = 'view',
    schema = 'staging',
    tags = ['staging', 'customers'],
    on_schema_change = 'sync_all_columns'
  )
}}

with source as (

  select * from {{ source('raw', 'customers') }}

),

renamed as (

  select
    -- Primary key
    {{ dbt_utils.generate_surrogate_key(['customer_id']) }} as customer_key,
    customer_id::varchar(64)                                as customer_id,

    -- Identity
    lower(trim(email))                                      as email,
    lower(trim(first_name))                                 as first_name,
    lower(trim(last_name))                                  as last_name,
    trim(first_name) || ' ' || trim(last_name)              as full_name,

    -- Segmentation
    lower(trim(customer_segment))                           as customer_segment,
    lower(trim(acquisition_channel))                        as acquisition_channel,
    upper(coalesce(country_code, 'UNKNOWN'))                as country_code,
    upper(coalesce(currency, 'USD'))                        as preferred_currency,

    -- Status flags
    case
      when lower(trim(is_active)) in ('true', '1', 'yes') then true
      else false
    end                                                     as is_active,
    case
      when lower(trim(is_subscribed)) in ('true', '1', 'yes') then true
      else false
    end                                                     as is_email_subscribed,

    -- Lifetime value metrics (raw, pre-aggregation)
    coalesce(lifetime_order_count::integer, 0)              as lifetime_order_count,
    coalesce(lifetime_revenue::decimal(18, 4), 0.0)         as lifetime_revenue,

    -- Dates
    first_order_date::timestamp                             as first_order_at,
    last_order_date::timestamp                              as last_order_at,
    created_at::timestamp                                   as customer_created_at,
    updated_at::timestamp                                   as customer_updated_at,

    -- Tenure in days
    {{ dbt.datediff('created_at::timestamp', dbt.current_timestamp(), 'day') }}
                                                            as customer_tenure_days,

    -- Metadata. loaded_at is when the row landed in raw, not when this view
    -- is queried, so fct_pipeline_health can measure real freshness.
    loaded_at::timestamp                                    as loaded_at,
    '{{ invocation_id }}'                                   as dbt_invocation_id

  from source

),

validated as (

  select *
  from renamed
  where
    customer_id is not null
    and email is not null
    and email like '%@%'  -- basic email format check

)

select * from validated
