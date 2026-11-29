# analytics_ga4 — GA4 로그 분석용 dbt (BigQuery)

가족 일기 앱 "Ameowzon"의 사용 현황과 서비스 상태를 보는 dbt 프로젝트다.
Firebase가 매일 BigQuery로 내보내는 GA4 로그(`events_*`)와 앱 서버의 일기·반응 데이터를 합쳐 Tableau 대시보드용 마트를 만든다.

## 왜 서버 데이터를 같이 쓰나

GA4만으로는 일기 수가 서버와 어긋난다.

- 앱이 업로드를 `error`로 기록했지만 서버에는 저장된 일기가 있다 (클라이언트 타임아웃으로 추정, 앱 코드로는 아직 확인하지 못했다).
- GA4 내보내기가 하루쯤 늦게 도착한다.
- iPhone은 GA4가 붙어 있지 않다.

그래서 **일기·반응의 건수는 서버 기준**(seed)으로 세고, GA4는 행동 로그(사용 시간, 출석, 업로드 시간, 알림 반응)에 쓴다.
서버와 GA4의 차이는 테스트로 감시한다.

## 데이터 흐름

```
Firebase → BigQuery events_*  ─┐
                               ├→ stg_ga4__events → int_diaries → fct_* 마트 → Tableau
서버 API → seeds/*.csv         ─┘   (scripts/refresh_server_seeds.py)
```

## 모델

| 계층 | 모델 | 내용 |
| --- | --- | --- |
| staging | `stg_ga4__events` | GA4 원본을 KST 날짜와 이벤트 파라미터를 꺼낸 형태로 정리 |
| intermediate | `int_diaries` | 성공한 일기 1건 = 1행 (GA4 + 서버 보정) |
| marts | `fct_member_daily` | 멤버 × 날짜: 사용 시간, 출석, 일기 수 |
| marts | `fct_family_daily` | 날짜별 가족 전체 |
| marts | `fct_diary_posting_daily` | 일기 작성 전후 비교 (리워드 효과) |
| marts | `fct_diary_participation` | 반응 참여율 |
| marts | `fct_diary_upload_daily` | 일기 업로드 시간 (5초 이상을 "느림"으로 봄) |
| marts | `fct_notification_daily` | 알림 수신·열람·제거 |

seed 6개: 가족 명단, 서버 일기, 서버 반응, 서버 갱신 시각, 과거 보정(backfill), 알려진 GA4 누락(`seed_known_ga4_gaps`).

## 테스트

`dbt build` 한 번에 데이터 테스트 26개가 돈다 (일반 테스트 20개 + 직접 만든 singular 테스트 6개).

| 종류 | 테스트 |
| --- | --- |
| 대사 (서로 다른 출처의 숫자가 맞는지) | 일기 합계가 서버 seed와 일치, 업로드 합계가 staging과 일치, 서버 일기가 GA4에도 있는지(`warn`) |
| 무결성 | 서버 일기는 작성자·날짜당 1건, 서버 반응은 존재하는 일기에만 달림 |
| 신선도 | 서버 seed가 48시간 안에 갱신됐는지 (`warn`) |

GA4가 늦게 도착하는 특성 때문에 일부 테스트는 `severity='warn'`이다.
이미 원인을 아는 누락은 `seed_known_ga4_gaps.csv`에 적어 경고에서 뺀다. 알려지지 않은 새 누락만 경고로 남는다.

## 준비와 실행

이 저장소에는 **실제 데이터가 없다.** seed의 형식과 가짜 예시 데이터는 `seeds_sample/`에 있고, 실제 seed는 `seeds/*.csv`로 두되 git에는 올리지 않는다.
dbt-core 1.12, dbt-bigquery 1.12를 쓴다.

```bash
cp .env.example .env                        # 저장소 루트에서 한 번. 값(GCP 프로젝트, GA4 데이터셋, 서버 주소·키)을 채운다
set -a; source .env; set +a                 # dbt가 읽을 환경 변수로 올린다
cd analytics_ga4
cp seeds_sample/*.csv seeds/                # 예시 데이터로 구조만 볼 때
dbt debug                                   # 연결 확인 (gcloud 로그인 필요)
python3 scripts/refresh_server_seeds.py     # 실제 서버 데이터 → seeds/*.csv (예시를 덮어쓴다)
dbt seed --full-refresh
dbt build                                   # 모델 + 테스트
```

- 인증은 gcloud 로그인(ADC)을 쓴다: `gcloud auth application-default login`.
- 서버 주소와 API 키는 `.env`(git 제외)에서만 읽는다. 코드와 git에는 없다.
- 가족 명단·보정·예외 seed(`seed_family_members`, `seed_diaries_backfill`, `seed_known_ga4_gaps`)는 직접 채운다. 예시는 `seeds_sample/`에 있다.
- 개발 데이터셋은 `dbt_dev`다 (`profiles.yml`). 운영(prod) 환경 분리는 아직 하지 않았다.

매일 자동으로 돌리는 방법은 [`../orchestration`](../orchestration/README.md)을 본다.

## 알려진 한계

- 일부 서버 일기는 GA4에 없다. 원인이 확인된 건은 예외 seed로 관리하고, 원인을 모르는 건은 경고로 남긴다.
- 알림 수신률은 서버가 보낸 건수가 필요한데 아직 연결하지 못했다 (열람률·제거율만 본다).
- GA4 원본 데이터는 저장소에 없다 (본인의 GA4 BigQuery 내보내기가 필요하다).
- 서버 seed는 스크립트를 돌린 시점의 스냅샷이다. 매일 갱신은 Airflow DAG가 한다.
- 증분 처리(incremental)는 쓰지 않는다. 데이터가 작고 GA4가 늦게 채워져서 매번 전체를 다시 만든다.
