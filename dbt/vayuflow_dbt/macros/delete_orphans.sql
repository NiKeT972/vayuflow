{# Remove fact rows whose natural key no longer exists upstream (silver re-keyed a station).
   Keeps the incremental fact an exact mirror of silver without a full refresh.
   A re-key re-loads the reading under its new station_key, so an orphan is always the
   old-key twin of a row this build (build_id) just wrote: same source, source station,
   pollutant and hour. Matching on that (index on pollutant, observed_hour) instead of
   anti-joining the whole year keeps the hourly run proportional to what changed. #}
{% macro delete_orphans(target, upstream, key_cols) -%}
    delete from {{ target }} as t
    using {{ target }} as n
    where n.build_id = '{{ invocation_id }}'
      and t.pollutant = n.pollutant and t.observed_hour = n.observed_hour
      and t.source = n.source and t.source_station_id = n.source_station_id
      and t.station_key <> n.station_key
      and not exists (
        select 1 from {{ upstream }} as u
        where {% for c in key_cols %}u.{{ c }} = t.{{ c }}{{ " and " if not loop.last }}{% endfor %}
      )
{%- endmacro %}
