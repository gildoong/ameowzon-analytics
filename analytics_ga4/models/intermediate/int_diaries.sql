with ga4 as (

    select
        concat(e.user_id, '_', cast(e.event_date_kst as string))  as diary_key,
        e.user_id                                                  as author_id,
        e.event_ts                                                 as submitted_at,
        e.event_date_kst                                           as diary_date,
        m.is_analyzed                                              as author_is_analyzed
    from {{ ref('stg_ga4__events') }} as e
    inner join {{ ref('seed_family_members') }} as m
        on e.user_id = m.user_id
    where e.event_name = 'diary_submitted'
      and e.result = 'success'

),

backfill as (

    select
        concat(b.user_id, '_', cast(b.diary_date as string))      as diary_key,
        b.user_id                                                  as author_id,
        cast(null as timestamp)                                    as submitted_at,
        b.diary_date                                               as diary_date,
        m.is_analyzed                                              as author_is_analyzed
    from {{ ref('seed_diaries_backfill') }} as b
    inner join {{ ref('seed_family_members') }} as m
        on b.user_id = m.user_id

),

combined as (

    select * from ga4
    union all
    select * from backfill

)

select *
from combined
where true
qualify row_number() over (
    partition by diary_key
    order by submitted_at desc nulls last
) = 1