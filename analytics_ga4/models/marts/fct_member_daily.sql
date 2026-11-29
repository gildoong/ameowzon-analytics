with members as (

    select
        m.user_id,
        m.role,
        m.generation,
        m.is_analyzed,
        min(e.event_date_kst) as first_date
    from {{ ref('seed_family_members') }} as m
    inner join {{ ref('stg_ga4__events') }} as e
        on e.user_id = m.user_id
    group by 1, 2, 3, 4

),

spine as (

    select
        m.user_id,
        m.role,
        m.generation,
        m.is_analyzed,
        d as activity_date
    from members as m,
        unnest(generate_date_array(m.first_date, current_date('Asia/Seoul'))) as d

),

diaries as (

    select
        author_id as user_id,
        diary_date as activity_date,
        count(*) as diaries_submitted
    from {{ ref('int_diaries') }}
    group by 1, 2

),

day_totals as (

    select
        diary_date as activity_date,
        count(*) as diaries_total
    from {{ ref('int_diaries') }}
    group by 1

),

reactions as (

    select
        user_id,
        event_date_kst as activity_date,
        countif(action = 'add'    and coalesce(target_user_id, '') != user_id) as reactions_added,
        countif(action = 'remove' and coalesce(target_user_id, '') != user_id) as reactions_removed,
        countif(action = 'add'    and target_user_id = user_id)                as self_reactions_added
    from {{ ref('stg_ga4__events') }}
    where event_name = 'reaction_toggled'
      and result = 'success'
    group by 1, 2

),

usage as (

    select
        user_id,
        event_date_kst as activity_date,
        round(sum(engagement_time_msec) / 1000)       as engagement_seconds,
        countif(event_name = 'session_start')         as sessions,
        countif(event_name = 'checkin_completed')     as checkin_events
    from {{ ref('stg_ga4__events') }}
    where user_id is not null
    group by 1, 2

)

select
    concat(s.user_id, '|', cast(s.activity_date as string))                      as member_day_key,
    s.activity_date,
    s.user_id,
    s.role,
    s.generation,
    s.is_analyzed,
    coalesce(d.diaries_submitted, 0)                                             as diaries_submitted,
    coalesce(t.diaries_total, 0) - coalesce(d.diaries_submitted, 0)              as diaries_by_others,
    coalesce(r.reactions_added, 0)                                               as reactions_added,
    coalesce(r.reactions_removed, 0)                                             as reactions_removed,
    coalesce(r.reactions_added, 0) - coalesce(r.reactions_removed, 0)            as reactions_net,
    coalesce(r.self_reactions_added, 0)                                          as self_reactions_added,
    coalesce(u.engagement_seconds, 0)                                            as engagement_seconds,
    coalesce(u.sessions, 0)                                                      as sessions,
    if(coalesce(u.checkin_events, 0) > 0, 1, 0)                                  as checked_in
from spine as s
left join diaries as d
    on s.user_id = d.user_id and s.activity_date = d.activity_date
left join day_totals as t
    on s.activity_date = t.activity_date
left join reactions as r
    on s.user_id = r.user_id and s.activity_date = r.activity_date
left join usage as u
    on s.user_id = u.user_id and s.activity_date = u.activity_date