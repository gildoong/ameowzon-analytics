select author_id, diary_date, count(*) as n
from {{ ref('seed_server_diaries') }}
group by 1, 2
having count(*) > 1
