{#
    Likes and comments should never exceed views. Live and upcoming broadcasts are excluded:
    YouTube reports 0 views for scheduled streams that never aired, while likes still accrue.
    Known real exceptions (2026-12-22): a Shakira video reporting 0 views with 5k likes, and a
    BLACKPINK ad with more likes than counted views. Thresholds are set where the test is used.
#}
{% test engagement_not_above_views(model, views_column='view_count', likes_column='like_count', comments_column='comment_count', exclude_where='false') %}
select *
from {{ model }}
where not ({{ exclude_where }})
  and (
        {{ likes_column }} > {{ views_column }}
     or {{ comments_column }} > {{ views_column }}
  )
{% endtest %}
