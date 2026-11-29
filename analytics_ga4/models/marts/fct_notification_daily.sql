select
    concat(e.user_id, '|', cast(e.event_date_kst as string))     as user_day_key,
    e.event_date_kst                                             as notification_date,
    e.user_id,
    m.role,
    countif(e.event_name = 'notification_receive')               as received,
    countif(e.event_name = 'notification_foreground')            as received_foreground,
    countif(e.event_name = 'notification_open')                  as opened,
    countif(e.event_name = 'notification_dismiss')               as dismissed
from {{ ref('stg_ga4__events') }} as e
inner join {{ ref('seed_family_members') }} as m
    on e.user_id = m.user_id
where e.event_name in (
    'notification_receive',
    'notification_foreground',
    'notification_open',
    'notification_dismiss'
)
group by 1, 2, 3, 4