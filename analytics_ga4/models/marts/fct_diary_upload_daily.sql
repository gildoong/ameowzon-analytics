with bounds as (

    select
        min(event_date_kst) as first_date,
        max(event_date_kst) as last_date
    from {{ ref('stg_ga4__events') }}

),

spine as (

    select d as upload_date
    from bounds,
        unnest(generate_date_array(first_date, last_date)) as d

),

uploads as (

    select
        e.event_date_kst as upload_date,
        count(*)                                                                         as uploads_total,
        countif(e.result = 'success')                                                    as uploads_success,
        countif(e.result = 'error')                                                      as uploads_error,
        countif(e.result = 'already_submitted')                                          as uploads_already_submitted,
        countif(e.upload_latency_ms >= {{ var('slow_upload_ms') }})                      as uploads_slow,
        countif(e.upload_latency_ms >= {{ var('slow_upload_ms') }} and e.result = 'error') as uploads_slow_error,
        countif(e.upload_latency_ms >= 10000)                                            as uploads_very_slow,
        max(e.upload_latency_ms)                                                         as max_latency_ms
    from {{ ref('stg_ga4__events') }} as e
    inner join {{ ref('seed_family_members') }} as m
        on e.user_id = m.user_id
    where e.event_name = 'diary_submitted'
      and e.upload_latency_ms is not null
    group by 1

)

select
    s.upload_date,
    coalesce(u.uploads_total, 0)              as uploads_total,
    coalesce(u.uploads_success, 0)            as uploads_success,
    coalesce(u.uploads_error, 0)              as uploads_error,
    coalesce(u.uploads_already_submitted, 0)  as uploads_already_submitted,
    coalesce(u.uploads_slow, 0)               as uploads_slow,
    coalesce(u.uploads_slow_error, 0)         as uploads_slow_error,
    coalesce(u.uploads_very_slow, 0)          as uploads_very_slow,
    u.max_latency_ms
from spine as s
left join uploads as u
    on s.upload_date = u.upload_date