"""ga4_daily: GA4 대시보드용 데이터를 매일 한 번 최신으로 만든다.

순서 (하나라도 실패하면 뒤 단계는 실행하지 않는다)

  target_date            기다릴 GA4 테이블 날짜를 정한다 (실행일의 하루 전, KST)
  wait_ga4_export        BigQuery에 events_YYYYMMDD 테이블이 생길 때까지 기다린다 (deferrable)
  refresh_server_seeds   서버의 일기·반응을 받아 seed CSV를 덮어쓴다
  dbt_seed               seed CSV를 BigQuery에 올린다
  dbt_build              모델과 테스트(대사·신선도 포함)를 모두 돌린다
  summarize_dbt          dbt 결과(run_results.json)를 요약한다 (XCom)
  branch_on_warnings     경고가 있으면 notify_warnings, 없으면 all_clear 로 갈라진다 (분기)
  notify_warnings        경고한 테스트 이름을 Slack으로 보낸다
  all_clear              경고가 없을 때 지나가는 빈 태스크
  daily_report           성공이든 실패든 마지막에 한 번 결과를 보낸다 (트리거 규칙 all_done)

알림
  - 태스크가 (재시도까지 끝내고) 실패하면 on_failure_callback이 바로 Slack으로 알린다.
  - 알림 주소는 Airflow Connection(slack_webhook)에만 있다. 연결이 없어도 파이프라인은 돌고,
    메시지는 .airflow/notify.log 에 남는다.

설계 메모
  - dbt는 Airflow와 다른 가상환경(~/.venvs/dbt-ga4)에 두고 그 실행 파일을 직접 부른다.
    같은 환경에 같이 깔면 패키지 버전이 부딪힐 수 있어서다 (의존성 격리).
  - dbt build는 매번 전체를 다시 만들어서(풀 리프레시) 같은 날을 여러 번 돌려도 결과가 같다 (멱등).
    그래서 catchup은 끄고, 밀린 날은 한 번만 다시 돌리면 된다.
  - 비밀값(서버 키)은 DAG 코드에 없다. 갱신 스크립트가 환경 변수나 저장소 루트의 .env 에서 읽는다.
  - Tableau를 BigQuery 라이브 연결로 붙이면 별도의 새로고침 단계가 필요 없다 (연결 전환은 이 DAG 밖의 일).
"""
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.google.cloud.sensors.bigquery import BigQueryTableExistenceSensor
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from ga4_pipeline import alerts
from ga4_pipeline.dbt_summary import summarize_run_results

# 필수 환경 변수 (start.sh가 저장소 루트의 .env 에서 읽어 온다). 없으면 DAG 가져오기 오류로 바로 드러난다.
BQ_PROJECT = os.environ["GCP_PROJECT"]
GA4_DATASET = os.environ["GA4_DATASET"]
GA4_PROJECT_DIR = os.environ.get("GA4_PROJECT_DIR", str(Path(__file__).resolve().parents[2] / "analytics_ga4"))
DBT_BIN = os.environ.get("DBT_BIN", str(Path.home() / ".venvs" / "dbt-ga4" / "bin" / "dbt"))

# 매일 오전 8시(KST). GA4 내보내기가 늦으면 센서가 최대 8시간까지 기다린다.
SCHEDULE = "0 8 * * *"
SENSOR_TIMEOUT = timedelta(hours=8)


def notify_failure(context):
    """태스크가 최종 실패하면 failure.log에 한 줄 남기고 Slack으로 알린다."""
    ti = context["ti"]
    home = Path(os.environ.get("AIRFLOW_HOME", "."))
    line = (
        f"{pendulum.now('Asia/Seoul').to_datetime_string()} KST FAILED "
        f"dag={ti.dag_id} task={ti.task_id} run={context.get('run_id')} try={ti.try_number}\n"
    )
    with open(home / "failure.log", "a", encoding="utf-8") as f:
        f.write(line)
    alerts.send(alerts.format_failure(ti.dag_id, ti.task_id, context.get("run_id"), ti.try_number))


@dag(
    dag_id="ga4_daily",
    description="GA4 + 서버 CSV → dbt seed/build (대시보드용 마트 갱신)",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 11, 28, tz="Asia/Seoul"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=10),
    default_args={
        "owner": "ameowzon",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_failure,
    },
    tags=["ga4", "dbt"],
)
def ga4_daily():
    @task
    def target_date(**context) -> str:
        """기다릴 GA4 테이블의 날짜. 실행 기준 시각의 하루 전(KST)을 YYYYMMDD로 돌려준다."""
        base = context.get("logical_date") or context.get("data_interval_end") or context["dag_run"].run_after
        return pendulum.instance(base).in_timezone("Asia/Seoul").subtract(days=1).strftime("%Y%m%d")

    wait_ga4_export = BigQueryTableExistenceSensor(
        task_id="wait_ga4_export",
        project_id=BQ_PROJECT,
        dataset_id=GA4_DATASET,
        table_id="events_{{ ti.xcom_pull(task_ids='target_date') }}",
        gcp_conn_id="google_cloud_default",
        poke_interval=600,
        timeout=int(SENSOR_TIMEOUT.total_seconds()),
        deferrable=True,
    )

    shell_env = {"GA4_PROJECT_DIR": GA4_PROJECT_DIR, "DBT_BIN": DBT_BIN}

    refresh_server_seeds = BashOperator(
        task_id="refresh_server_seeds",
        bash_command='cd "$GA4_PROJECT_DIR" && python3 scripts/refresh_server_seeds.py',
        env=shell_env,
        append_env=True,
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command='cd "$GA4_PROJECT_DIR" && "$DBT_BIN" seed --full-refresh --no-use-colors',
        env=shell_env,
        append_env=True,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command='cd "$GA4_PROJECT_DIR" && "$DBT_BIN" build --no-use-colors',
        env=shell_env,
        append_env=True,
    )

    @task
    def summarize_dbt() -> dict:
        """dbt build가 남긴 run_results.json을 읽어 PASS/WARN/ERROR 건수와 경고한 테스트를 요약한다."""
        return summarize_run_results(Path(GA4_PROJECT_DIR) / "target" / "run_results.json")

    @task.branch
    def branch_on_warnings(summary: dict) -> str:
        """경고(또는 오류)가 하나라도 있으면 notify_warnings, 없으면 all_clear 로 보낸다."""
        return "notify_warnings" if (summary["warn"] or summary["error"]) else "all_clear"

    @task
    def notify_warnings(summary: dict) -> None:
        alerts.send(alerts.format_warnings(summary))

    all_clear = EmptyOperator(task_id="all_clear")

    # 실패한 태스크의 알림은 이미 갔으므로 이 태스크는 실패 콜백을 쓰지 않는다 (알림이 두 번 가지 않게).
    @task(trigger_rule="all_done", on_failure_callback=None)
    def daily_report(**context) -> None:
        """앞 단계가 성공했든 실패했든(all_done) 마지막에 하루 한 번 결과를 알린다.

        파이프라인이 끝까지 못 갔으면(요약이 없으면) 알린 뒤 스스로도 실패 처리한다.
        이 태스크가 DAG의 마지막이라, 성공으로 끝나면 실패한 실행이 화면에서 초록색으로 보이기 때문이다.
        """
        summary = context["ti"].xcom_pull(task_ids="summarize_dbt")
        alerts.send(alerts.format_daily(summary))
        if summary is None:
            raise AirflowFailException("파이프라인이 끝까지 가지 못했습니다 (summarize_dbt 결과 없음)")

    summary = summarize_dbt()
    warn_alert = notify_warnings(summary)
    report = daily_report()

    target_date() >> wait_ga4_export >> refresh_server_seeds >> dbt_seed >> dbt_build >> summary
    branch_on_warnings(summary) >> [warn_alert, all_clear]
    [warn_alert, all_clear] >> report


ga4_daily()
