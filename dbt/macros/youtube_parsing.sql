{#
    ISO 8601 duration (PT3M45S, PT1H2M, P0D) -> seconds.
    Postgres parses ISO 8601 durations natively as intervals, so no regex is needed.
#}
{% macro iso8601_duration_to_seconds(column) -%}
    extract(epoch from ({{ column }})::interval)::integer
{%- endmacro %}

{#
    topicDetails.topicCategories holds Wikipedia URLs like
    https://en.wikipedia.org/wiki/Entertainment. Return the last path segments as a text[].
#}
{% macro topic_slugs(payload) -%}
    array(
        select regexp_replace(topic_url, '^.*/', '')
        from jsonb_array_elements_text(coalesce({{ payload }} -> 'topicDetails' -> 'topicCategories', '[]'::jsonb)) as topic_url
        order by 1
    )
{%- endmacro %}
