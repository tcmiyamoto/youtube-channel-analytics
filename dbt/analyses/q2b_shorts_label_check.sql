-- Q2b. How good are duration rules at spotting Shorts? Compared against YouTube's own
-- labels, for videos whose channel Shorts list is complete (short_label_source = 'shorts_playlist').
--   naive rule:      any video of 3 minutes or less
--   date-aware rule: <= 60s since Shorts launched, <= 180s since Oct 2024 (the model's fallback)

with labelled as (

    select
        is_short                                               as youtube_says_short,
        duration_seconds <= {{ var('shorts_max_seconds') }}    as naive_rule,
        is_short_by_duration                                   as date_aware_rule
    from {{ ref('dim_video') }}
    where short_label_source = 'shorts_playlist'

)

select
    rule,
    count(*)                                                              as videos,
    round(100.0 * avg((predicted = youtube_says_short)::int), 1)          as pct_agree,
    count(*) filter (where predicted and not youtube_says_short)          as false_shorts,
    count(*) filter (where not predicted and youtube_says_short)          as missed_shorts
from labelled
cross join lateral (values ('naive: <= 180s', naive_rule), ('date-aware', date_aware_rule)) as rules (rule, predicted)
group by rule
order by pct_agree
