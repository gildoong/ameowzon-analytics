# ameowzon-analytics

가족 일기 앱 "Ameowzon"의 사용 현황과 서비스 상태를 보는 데이터 파이프라인이다.
Firebase GA4 로그(BigQuery)와 앱 서버 데이터를 dbt로 합쳐 Tableau 대시보드용 마트를 만들고, Airflow로 매일 갱신하며 이상이 있으면 Slack으로 알린다.

> **참고용 구현이다.** 실제 가족 데이터와 서버 주소·키는 저장소에 없다 (seed는 가짜 예시, 설정은 `.env`).
> GA4 원본 데이터도 없어서 그대로 실행할 수는 없고, 설계와 코드를 보여 주는 용도다.

## 구조

```
Firebase GA4 ──→ BigQuery events_* ─┐
                                     ├→ dbt (analytics_ga4) → 마트 → Tableau 대시보드
앱 서버 API ───→ seeds/*.csv ───────┘
                          ▲
            Airflow DAG ga4_daily (매일 08:00 KST) ── 실패·경고 → Slack
```

| 폴더 | 내용 | 문서 |
| --- | --- | --- |
| [`analytics_ga4/`](analytics_ga4/) | dbt 프로젝트: staging, intermediate, marts 8개 모델, seed 6개, 데이터 테스트 26개 | [README](analytics_ga4/README.md) |
| [`orchestration/`](orchestration/) | Airflow DAG `ga4_daily`, Slack 알림, 테스트 19개 | [README](orchestration/README.md) |

## 설계에서 신경 쓴 점

- **서버를 진실의 원천으로 둔다.** GA4만 보면 일기 수가 서버와 어긋난다 (앱이 error로 기록했지만 서버에는 저장된 경우, 내보내기 지연, iPhone 미연동). 그래서 건수는 서버 seed로 세고, GA4는 행동 로그에 쓴다.
- **어긋남을 테스트로 감시한다.** 서버와 GA4의 일기 수 대사, 업로드 합계 대사, 서버 seed 신선도(48시간) 테스트를 둔다. 원인을 아는 누락은 예외 seed로 빼서, 경고가 오면 새 문제라는 뜻이 되게 했다.
- **실패가 초록색으로 보이지 않게 한다.** 마지막 보고 태스크가 앞 단계 실패를 가려서 실패한 실행이 `success`로 보이던 문제를 찾아 고쳤다.
- **비밀값은 코드에 없다.** 서버 주소·키·GCP 프로젝트는 `.env`에서만 읽고, Slack 웹훅 주소는 Airflow Connection에만 둔다.

## 현재 상태

| 항목 | 상태 |
| --- | --- |
| dbt 모델·테스트 | 구현, 실제 데이터로 실행 확인 |
| Airflow 정상·경고·실패 경로와 Slack 알림 | 수동 실행으로 확인 (실패 경로는 일부러 만든 실패) |
| 매일 08:00 자동 실행 | **검증 중.** 로컬 맥에서 도는 구성이라 맥이 켜져 있어야 한다. 첫 자동 실행은 맥 슬립으로 실패했다 |
| Tableau 대시보드 | 2개 완성, 3번(서비스 상태) 조립 중. BigQuery 라이브 연결로의 전환은 아직 하지 않았다 |
| 알림 수신률 | 서버 발송 건수 연동 전이라 열람률·제거율만 본다 |

## 로컬에서 보려면

각 폴더의 README를 따른다. 공통 설정은 `.env.example`을 `.env`로 복사해 채우는 것이다.
