{{
    config(
        materialized='incremental',
        unique_key=['channel_id', 'snapshot_date'],
        incremental_strategy='delete+insert'
    )
}}
{#
    One row per channel per snapshot date. Each backfill run and each weekly refresh adds
    a snapshot, so this grows into a history of subscribers and views.
    Incremental: a run only reprocesses the last few snapshot days (a same-day reload
    replaces those rows via delete+insert) instead of rebuilding the whole history.
#}

select
    channel_id,
    snapshot_date,
    extracted_at,
    subscriber_count,
    view_count,
    video_count
from {{ ref('stg_youtube__channels') }}

{% if is_incremental() %}
where snapshot_date >= (
    select max(snapshot_date) - {{ var('incremental_lookback_days') }} from {{ this }}
)
{% endif %}
