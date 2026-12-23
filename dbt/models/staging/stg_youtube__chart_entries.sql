-- One row per chart position per region per snapshot date.
with source as (
    select * from {{ source('youtube', 'raw_chart_entries') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by snapshot_date, region_code, rank
            order by extracted_at desc
        ) as row_num
    from source
)

select
    snapshot_date,
    region_code,
    rank as chart_rank,
    video_id,
    extracted_at,
    run_id
from deduped
where row_num = 1
