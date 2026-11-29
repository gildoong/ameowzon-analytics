select
    event_name,
    user_id,
    timestamp_micros(event_timestamp)                       as event_ts,
    date(timestamp_micros(event_timestamp), 'Asia/Seoul')   as event_date_kst,
    {{ get_event_param('result') }}          as result,
    {{ get_event_param('action') }}          as action,
    {{ get_event_param('target_user_id') }}  as target_user_id,
    {{ get_event_param('surface') }}         as surface,
    {{ get_event_param('engagement_time_msec', 'int') }}  as engagement_time_msec,
    {{ get_event_param('upload_latency_ms', 'int') }}     as upload_latency_ms,
    platform
from {{ source('ga4', 'events') }}
where _table_suffix >= '{{ var("start_suffix") }}'