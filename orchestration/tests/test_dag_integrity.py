"""DAG가 깨지지 않았는지 확인한다 (Airflow를 띄우지 않고 DAG 파일만 읽는다).

실행: orchestration 폴더에서  uv run pytest -v
"""
import os
import tempfile
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"

# 한 줄로 이어진 본 파이프라인
MAIN_CHAIN = [
    "target_date",
    "wait_ga4_export",
    "refresh_server_seeds",
    "dbt_seed",
    "dbt_build",
    "summarize_dbt",
]
ALL_TASKS = set(MAIN_CHAIN) | {"branch_on_warnings", "notify_warnings", "all_clear", "daily_report"}


@pytest.fixture(scope="module")
def dagbag():
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow_test_"))
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
    os.environ.setdefault("GCP_PROJECT", "example-project")  # DAG가 요구하는 값 (테스트용 예시)
    os.environ.setdefault("GA4_DATASET", "analytics_000000000")
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS_DIR), bundle_path=DAGS_DIR, bundle_name="ga4-dags")


@pytest.fixture(scope="module")
def dag(dagbag):
    # get_dag()는 Airflow 3에서 DB를 조회하므로, 파일에서 읽어 둔 dags 딕셔너리를 쓴다.
    return dagbag.dags.get("ga4_daily")


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_dag_is_loaded(dag):
    assert dag is not None
    assert set(dag.task_ids) == ALL_TASKS


def test_main_chain_runs_in_order(dag):
    """본 파이프라인의 각 태스크는 바로 앞 태스크 하나에만 의존한다 (한 줄로 이어진 순서)."""
    for previous, current in zip(MAIN_CHAIN, MAIN_CHAIN[1:]):
        assert dag.get_task(current).upstream_task_ids == {previous}
    assert dag.get_task(MAIN_CHAIN[0]).upstream_task_ids == set()


def test_failed_step_blocks_the_next_ones(dag):
    """앞 단계가 실패하면 뒤 단계를 실행하지 않는다 (기본 트리거 규칙)."""
    for task_id in MAIN_CHAIN[1:]:
        assert str(dag.get_task(task_id).trigger_rule) in ("all_success", "TriggerRule.ALL_SUCCESS")


def test_branch_leads_to_warning_alert_or_all_clear(dag):
    assert dag.get_task("branch_on_warnings").downstream_task_ids == {"notify_warnings", "all_clear"}
    assert dag.get_task("branch_on_warnings").upstream_task_ids == {"summarize_dbt"}


def test_daily_report_runs_even_after_a_failure(dag):
    """성공이든 실패든 마지막에 한 번 알려야 해서 all_done 이다."""
    report = dag.get_task("daily_report")
    assert str(report.trigger_rule) in ("all_done", "TriggerRule.ALL_DONE")
    assert report.upstream_task_ids == {"notify_warnings", "all_clear"}
    assert report.downstream_task_ids == set()


def test_safe_defaults(dag):
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.dagrun_timeout is not None
    for task in dag.tasks:
        assert task.retries >= 1, task.task_id
        if task.task_id != "daily_report":  # daily_report는 알림 중복을 피하려고 콜백이 없다
            assert task.on_failure_callback, task.task_id


def test_daily_report_fails_when_pipeline_did_not_finish(dag, monkeypatch):
    """앞 단계가 실패해 요약이 없으면 알린 뒤 스스로도 실패해, 실행이 초록색으로 보이지 않게 한다."""
    from airflow.sdk.exceptions import AirflowFailException
    from ga4_pipeline import alerts

    sent = []
    monkeypatch.setattr(alerts, "send", lambda text: sent.append(text))
    report = dag.get_task("daily_report")
    assert not report.on_failure_callback

    class _TI:
        def __init__(self, value):
            self.value = value

        def xcom_pull(self, task_ids):
            return self.value

    with pytest.raises(AirflowFailException):
        report.python_callable(ti=_TI(None))
    assert sent and sent[0].startswith("❌")

    ok = {"ok": 38, "warn": 0, "error": 0, "skipped": 0, "warnings": [], "errors": [], "elapsed_seconds": 20, "total": 38}
    report.python_callable(ti=_TI(ok))  # 요약이 있으면 실패하지 않는다
    assert sent[-1].startswith("✅")


def test_sensor_timeout_is_shorter_than_dag_timeout(dag):
    sensor = dag.get_task("wait_ga4_export")
    assert sensor.timeout < dag.dagrun_timeout.total_seconds()
