with diaries as (

    select diary_id, author_id, diary_date
    from {{ ref('seed_server_diaries') }}

),

reactors as (

    select user_id as reactor_id, role, generation, joined_date
    from {{ ref('seed_family_members') }}
    where is_analyzed

),

eligible as (

    select
        d.diary_id,
        d.author_id,
        d.diary_date,
        r.reactor_id,
        r.role,
        r.generation
    from diaries as d
    cross join reactors as r
    where r.reactor_id != d.author_id
      and r.joined_date <= d.diary_date

),

reacted as (

    select distinct diary_id, reactor_id
    from {{ ref('seed_server_reactions') }}

)

select
    concat(e.diary_id, '|', e.reactor_id)                      as participation_key,
    e.diary_id,
    e.author_id,
    e.diary_date,
    e.reactor_id,
    e.role,
    e.generation,
    case
        when e.diary_date < date_sub(date('{{ var("reward_start_date") }}'), interval 1 day) then 'pre'
        when e.diary_date < date('{{ var("reward_start_date") }}') then 'transition'
        else 'post'
    end                                                         as period,
    rc.reactor_id is not null                                   as reacted
from eligible as e
left join reacted as rc
    on e.diary_id = rc.diary_id and e.reactor_id = rc.reactor_id