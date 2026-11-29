select a.n_mart, b.n_stg
from (select sum(uploads_total) as n_mart from {{ ref('fct_diary_upload_daily') }}) as a
cross join (
    select count(*) as n_stg
    from {{ ref('stg_ga4__events') }} as e
    inner join {{ ref('seed_family_members') }} as m
        on e.user_id = m.user_id
    where e.event_name = 'diary_submitted'
      and e.upload_latency_ms is not null
) as b
where a.n_mart != b.n_stg