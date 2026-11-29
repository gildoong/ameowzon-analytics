with bounds as (

    select max(diary_date) as last_date
    from {{ ref('seed_server_diaries') }}

),

members as (

    select user_id, role, generation, is_analyzed, joined_date
    from {{ ref('seed_family_members') }}

),

spine as (

    select
        m.user_id,
        m.role,
        m.generation,
        m.is_analyzed,
        d as diary_date
    from members as m
    cross join bounds as b
    cross join unnest(generate_date_array(m.joined_date, b.last_date)) as d

),

posted as (

    select
        author_id as user_id,
        diary_date,
        count(*) as diaries_posted
    from {{ ref('seed_server_diaries') }}
    group by 1, 2

)

select
    concat(s.user_id, '|', cast(s.diary_date as string))                       as member_day_key,
    s.diary_date,
    s.user_id,
    s.role,
    s.generation,
    s.is_analyzed,
    coalesce(p.diaries_posted, 0)                                              as diaries_posted,
    case
        when s.diary_date < date_sub(date('{{ var("reward_start_date") }}'), interval 1 day) then 'pre'
        when s.diary_date < date('{{ var("reward_start_date") }}') then 'transition'
        else 'post'
    end                                                                        as period
from spine as s
left join posted as p
    on s.user_id = p.user_id and s.diary_date = p.diary_date