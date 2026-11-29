select r.diary_id, r.reactor_id
from {{ ref('seed_server_reactions') }} as r
left join {{ ref('seed_server_diaries') }} as d
    on r.diary_id = d.diary_id
where d.diary_id is null