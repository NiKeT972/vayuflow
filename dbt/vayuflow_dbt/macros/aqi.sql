{# Hour key used by dim_time and the facts: UTC YYYYMMDDHH as bigint. #}
{% macro time_key(ts) -%}
    to_char({{ ts }} at time zone 'UTC', 'YYYYMMDDHH24')::bigint
{%- endmacro %}

{# timestamptz -> IST wall-clock timestamp (display / AQI day only; storage stays UTC). #}
{% macro to_ist(ts) -%}
    (({{ ts }} at time zone 'UTC') + interval '{{ var("ist_offset") }}')
{%- endmacro %}

{# IST calendar date of a UTC timestamp (the AQI "day"). #}
{% macro aqi_date(ts) -%}
    {{ to_ist(ts) }}::date
{%- endmacro %}

{% macro aqi_category(aqi) -%}
    case
        when {{ aqi }} is null then null
        when {{ aqi }} <= 50 then 'Good'
        when {{ aqi }} <= 100 then 'Satisfactory'
        when {{ aqi }} <= 200 then 'Moderate'
        when {{ aqi }} <= 300 then 'Poor'
        when {{ aqi }} <= 400 then 'Very Poor'
        else 'Severe'
    end
{%- endmacro %}

{# Linear interpolation inside the CPCB band: I = Ilo + (Ihi - Ilo) * (C - Clo) / (Chi - Clo).
   Bands are continuous (each starts where the previous ends); above the top band the
   sub-index is capped at 500. #}
{% macro sub_index(conc, bp) -%}
    round(
        {{ bp }}.aqi_lo + ({{ bp }}.aqi_hi - {{ bp }}.aqi_lo)
        * (least({{ conc }}, {{ bp }}.conc_hi) - {{ bp }}.conc_lo)
        / nullif({{ bp }}.conc_hi - {{ bp }}.conc_lo, 0)
    )::int
{%- endmacro %}
