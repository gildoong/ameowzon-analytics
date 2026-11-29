# orchestration — GA4 파이프라인 Airflow

매일 한 번 `analytics_ga4`(dbt) 데이터를 최신으로 만든다. Tableau를 BigQuery 라이브 연결로 붙이면 별도의 새로고침 단계가 필요 없다 (Tableau 쪽 연결 전환은 아직 하지 않았다).

로컬 맥에서 도는 구성이라 맥이 켜져 있어야 한다. 정상·경고·실패 경로는 수동 실행으로 확인했고, 오전 8시 자동 실행은 아직 검증 중이다 (첫 실행은 맥 슬립으로 실패했다).

## DAG: `ga4_daily` (매일 08:00 KST)

```
target_date → wait_ga4_export → refresh_server_seeds → dbt_seed → dbt_build → summarize_dbt
                                                                                  │
                                                                         branch_on_warnings
                                                                          ├─ notify_warnings ─┐
                                                                          └─ all_clear ───────┤
                                                                                       daily_report (all_done)
```

| 태스크 | 하는 일 |
| --- | --- |
| `target_date` | 기다릴 GA4 테이블 날짜를 정한다 (실행일의 하루 전, KST) |
| `wait_ga4_export` | `events_YYYYMMDD` 테이블이 생길 때까지 기다린다 (deferrable, 최대 8시간) |
| `refresh_server_seeds` | 서버의 일기·반응을 받아 seed CSV를 덮어쓴다 |
| `dbt_seed` | seed를 BigQuery에 올린다 (`--full-refresh`) |
| `dbt_build` | 모델과 테스트(대사·신선도 포함)를 모두 돌린다 |
| `summarize_dbt` | `run_results.json`을 읽어 PASS/WARN/ERROR 건수와 경고한 테스트를 요약한다 (XCom) |
| `branch_on_warnings` | 경고가 있으면 `notify_warnings`, 없으면 `all_clear` |
| `notify_warnings` | 경고한 테스트 이름을 알린다 |
| `daily_report` | 성공이든 실패든(`all_done`) 마지막에 하루 한 번 결과를 알린다. 파이프라인이 끝까지 못 갔으면 알린 뒤 스스로도 실패해서, 실패한 실행이 화면에서 초록색으로 보이지 않는다 |

앞 단계가 실패하면 뒤 단계는 실행하지 않는다. 태스크가 (재시도까지 끝내고) 실패하면 즉시 알림이 가고 `.airflow/failure.log`에도 한 줄이 남는다.

## 알림

- 보내는 곳은 Slack Incoming Webhook이다. 주소는 코드나 git에 없고 **Airflow Connection `slack_webhook`** 에만 둔다.
- 연결이 없어도 파이프라인은 돈다. 모든 알림 문구는 `.airflow/notify.log`에도 남는다.
- 메시지에는 DAG·태스크 이름, 날짜, 건수, 테스트 이름만 담는다 (일기 내용, 서버 주소, 키 없음).

Slack 연결 만들기 (Airflow 화면 `http://localhost:8091` → Admin → Connections → Add)

| 항목 | 값 |
| --- | --- |
| Connection Id | `slack_webhook` |
| Connection Type | Slack Incoming Webhook |
| Slack Webhook Endpoint | `https://hooks.slack.com/services` |
| Webhook Token | 웹훅 주소에서 `https://hooks.slack.com/services/` 뒤의 `T…/B…/…` 부분 |

웹훅 주소는 비밀이다. 채팅이나 저장소에 붙여 넣지 않는다.

## 실행

```bash
cp .env.example .env # 저장소 루트에서 한 번. 값을 채운다 (GCP_PROJECT, GA4_DATASET, 서버 주소·키)
cd orchestration
uv sync              # 처음 한 번 (.venv에 Airflow 설치)
chmod +x start.sh    # 처음 한 번
./start.sh           # UI: http://localhost:8091  (admin / admin), 종료 Ctrl+C
```

- 인증은 gcloud 로그인(ADC)을 그대로 쓴다. 만료되면 `gcloud auth application-default login`.
- 맥이 꺼져 있거나 USB가 빠져 있으면 돌지 않는다. dbt가 매번 전체를 다시 만들어서, 밀린 날은 한 번만 다시 돌리면 된다.
- dbt는 Airflow와 다른 가상환경(`~/.venvs/dbt-ga4`)에 두고 그 실행 파일을 직접 부른다 (의존성 격리).
- 코드를 고친 뒤에는 `./start.sh`를 껐다가 다시 켠다 (`PYTHONPATH`에 `include/`가 들어간다).

## 구조

```
orchestration/
├── start.sh                  # 이 프로젝트 전용 Airflow 실행
├── dags/ga4_daily.py         # DAG
├── include/ga4_pipeline/     # DAG가 가져다 쓰는 공용 코드
│   ├── dbt_summary.py        #   run_results.json 요약 (순수 함수)
│   └── alerts.py             #   알림 문구 만들기와 보내기
└── tests/                    # DAG 무결성, 요약, 알림 문구 테스트
```

## 테스트

```bash
uv run pytest -v     # DAG 구조·순서·재시도, dbt 요약, 알림 문구
```
