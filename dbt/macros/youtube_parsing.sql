{#
    ISO 8601 duration (PT3M45S, PT1H2M, P0D) -> seconds.
    Postgres parses ISO 8601 durations natively as intervals, so no regex is needed.
#}
{% macro iso8601_duration_to_seconds(column) -%}
    extract(epoch from ({{ column }})::interval)::integer
{%- endmacro %}

{#
    topicDetails.topicCategories holds Wikipedia URLs like
    https://en.wikipedia.org/wiki/Hip_hop_music. Return the last path segments as a text[].
#}
{% macro topic_slugs(payload) -%}
    array(
        select regexp_replace(topic_url, '^.*/', '')
        from jsonb_array_elements_text(coalesce({{ payload }} -> 'topicDetails' -> 'topicCategories', '[]'::jsonb)) as topic_url
        order by 1
    )
{%- endmacro %}

{# Map a text[] of topic slugs to distinct API-derived genres via the topic_genre_map seed. #}
{% macro api_genres(topic_slugs_column) -%}
    array(
        select distinct m.api_genre
        from {{ ref('topic_genre_map') }} as m
        where m.topic_slug = any({{ topic_slugs_column }})
        order by 1
    )
{%- endmacro %}

{# The seed genres those topics correspond to (asian music -> k-pop), for agreement checks. #}
{% macro api_seed_genres(topic_slugs_column) -%}
    array(
        select distinct m.seed_genre
        from {{ ref('topic_genre_map') }} as m
        where m.topic_slug = any({{ topic_slugs_column }})
        order by 1
    )
{%- endmacro %}
