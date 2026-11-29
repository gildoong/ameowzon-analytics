select a.n_mart, b.n_seed
from (select sum(diaries_posted) as n_mart from {{ ref('fct_diary_posting_daily') }}) as a
cross join (select count(*) as n_seed from {{ ref('seed_server_diaries') }}) as b
where a.n_mart != b.n_seed