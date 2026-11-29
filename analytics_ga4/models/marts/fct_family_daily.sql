with member_days as (

    select
        activity_date,
        countif(is_analyzed)                                   as active_members,
        sum(if(is_analyzed, reactions_added, 0))               as reactions_added,
        sum(if(is_analyzed, reactions_removed, 0))             as reactions_removed
    from {{ ref('fct_member_daily') }}
    group by 1

),

diaries as (

    select
        diary_date as activity_date,
        count(*) as diaries_total
    from {{ ref('int_diaries') }}
    group by 1

)

select
    m.activity_date,
    m.active_members,
    coalesce(d.diaries_total, 0)                                          as diaries_total,
    m.reactions_added,
    m.reactions_removed,
    m.reactions_added - m.reactions_removed                               as reactions_net,
    safe_divide(m.reactions_added, m.active_members)                      as reactions_per_member,
    safe_divide(m.reactions_added, coalesce(d.diaries_total, 0))          as reactions_per_diary
from member_days as m
left join diaries as d
    on m.activity_date = d.activity_date