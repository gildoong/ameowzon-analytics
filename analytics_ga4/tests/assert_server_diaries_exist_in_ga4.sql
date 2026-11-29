{{ config(severity='warn') }}

select d.author_id, d.diary_date
from {{ ref('seed_server_diaries') }} as d
left join {{ ref('int_diaries') }} as g
    on g.author_id = d.author_id
   and g.diary_date = d.diary_date
left join {{ ref('seed_known_ga4_gaps') }} as k
    on k.author_id = d.author_id
   and k.diary_date = d.diary_date
where d.diary_date >= date('{{ var("reward_start_date") }}')
  and d.diary_date <= (select max(event_date_kst) from {{ ref('stg_ga4__events') }})
  and d.author_id != 'family_me'
  and g.diary_key is null
  and k.diary_date is null
