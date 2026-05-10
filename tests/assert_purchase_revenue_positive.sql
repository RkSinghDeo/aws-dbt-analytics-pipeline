-- Custom dbt test: assert that purchase event rows always have positive total_revenue.
-- This test returns rows that FAIL the assertion (dbt treats any returned rows as failures).

select
  revenue_date,
  event_type,
  acquisition_channel,
  total_revenue
from {{ ref('fct_revenue') }}
where
  event_type = 'purchase'
  and total_revenue <= 0
