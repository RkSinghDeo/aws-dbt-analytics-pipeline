{% macro safe_divide(numerator, denominator) %}
  {#-
    safe_divide: Division that returns null instead of raising a division-by-zero error.

    Usage:
      {{ safe_divide('sum(revenue)', 'count(orders)') }}
      {{ safe_divide('a', 'b') }}

    Notes:
    - Both arguments are rendered as raw SQL expressions — pass column names or expressions.
    - Returns null when denominator evaluates to 0 or null.
    - Compatible with Redshift, Snowflake, BigQuery, and DuckDB.
  -#}
  case
    when ({{ denominator }}) = 0 or ({{ denominator }}) is null
      then null
    else ({{ numerator }})::decimal(28, 10) / ({{ denominator }})::decimal(28, 10)
  end
{% endmacro %}
