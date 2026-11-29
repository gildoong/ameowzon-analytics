{% macro get_event_param(param_name, param_type='string') %}
  {#-
    GA4 event_params 중첩 STRUCT ARRAY에서 특정 키의 값을 안전하게 추출하는 Jinja 매크로.
    반복적인 CROSS JOIN UNNEST 구문을 제거하여 쿼리 가독성을 높이고 스캔 비용을 최적화함.

    사용 예시:
      {{ get_event_param('notification_type', 'string') }} AS notification_type,
      {{ get_event_param('step_count', 'int') }} AS step_count
  -#}
  (
    SELECT 
      value.{{ param_type }}_value 
    FROM UNNEST(event_params) 
    WHERE key = '{{ param_name }}'
  )
{% endmacro %}
