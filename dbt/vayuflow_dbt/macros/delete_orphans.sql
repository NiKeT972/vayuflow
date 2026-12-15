{# Remove fact rows whose natural key no longer exists upstream (e.g. silver re-keyed a
   station). Keeps the incremental fact an exact mirror of silver without a full refresh. #}
{% macro delete_orphans(target, upstream, key_cols) -%}
    delete from {{ target }} as t
    where not exists (
        select 1 from {{ upstream }} as u
        where {% for c in key_cols %}u.{{ c }} = t.{{ c }}{{ " and " if not loop.last }}{% endfor %}
    )
{%- endmacro %}
