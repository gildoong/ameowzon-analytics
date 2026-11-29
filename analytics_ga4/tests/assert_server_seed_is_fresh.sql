{{ config(severity='warn') }}

with latest as (
    select
        max(refreshed_at) as refreshed_at,
        count(*) as n
    from {{ ref('seed_server_meta') }}
)

select refreshed_at, n
from latest
where n = 0
   or refreshed_at is null
   or refreshed_at < timestamp_sub(current_timestamp(), interval 48 hour)