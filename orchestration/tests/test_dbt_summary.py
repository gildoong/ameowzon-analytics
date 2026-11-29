"""dbt 결과 요약과 알림 메시지 만들기를 확인한다 (순수 함수라 Airflow 없이 돈다)."""
import json

import pytest
from ga4_pipeline import alerts
from ga4_pipeline.dbt_summary import summarize_run_results


def _write(tmp_path, results, elapsed=12.4):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"results": results, "elapsed_time": elapsed}), encoding="utf-8")
    return path


def _result(unique_id, status, failures=None):
    return {"unique_id": unique_id, "status": status, "failures": failures}


def test_counts_each_status(tmp_path):
    path = _write(
        tmp_path,
        [
            _result("model.analytics_ga4.fct_member_daily", "success"),
            _result("seed.analytics_ga4.seed_server_meta", "success"),
            _result("test.analytics_ga4.unique_int_diaries_diary_key.abc123", "pass"),
            _result("test.analytics_ga4.assert_server_diaries_exist_in_ga4", "warn", failures=3),
            _result("test.analytics_ga4.assert_posting_total_equals_server_seed", "fail", failures=1),
            _result("test.analytics_ga4.not_null_x.def456", "skipped"),
        ],
    )
    summary = summarize_run_results(path)
    assert (summary["ok"], summary["warn"], summary["error"], summary["skipped"]) == (3, 1, 1, 1)
    assert summary["total"] == 6
    assert summary["elapsed_seconds"] == 12


def test_warning_and_error_names_are_readable(tmp_path):
    path = _write(
        tmp_path,
        [
            _result("test.analytics_ga4.assert_server_diaries_exist_in_ga4", "warn", failures=3),
            _result("test.analytics_ga4.unique_int_diaries_diary_key.abc123", "error"),
        ],
    )
    summary = summarize_run_results(path)
    assert summary["warnings"] == [{"name": "assert_server_diaries_exist_in_ga4", "failures": 3}]
    assert summary["errors"] == [{"name": "unique_int_diaries_diary_key", "failures": None}]


def test_all_pass_has_no_warnings(tmp_path):
    summary = summarize_run_results(_write(tmp_path, [_result("model.analytics_ga4.m", "success")]))
    assert summary["warn"] == 0 and summary["error"] == 0 and summary["warnings"] == []


@pytest.fixture
def ok_summary():
    return {"ok": 38, "warn": 0, "error": 0, "skipped": 0, "warnings": [], "errors": [], "elapsed_seconds": 20, "total": 38}


def test_daily_message_for_success(ok_summary):
    text = alerts.format_daily(ok_summary)
    assert text.startswith("✅") and "PASS 38" in text and "WARN 0" in text


def test_daily_message_for_warning(ok_summary):
    ok_summary.update(warn=1, ok=37)
    assert alerts.format_daily(ok_summary).startswith("⚠️")


def test_daily_message_when_pipeline_did_not_finish():
    assert alerts.format_daily(None).startswith("❌")


def test_warning_message_lists_test_names(ok_summary):
    ok_summary.update(warn=1, warnings=[{"name": "assert_server_diaries_exist_in_ga4", "failures": 3}])
    text = alerts.format_warnings(ok_summary)
    assert "assert_server_diaries_exist_in_ga4" in text and "3행" in text


def test_failure_message_has_task_and_run():
    text = alerts.format_failure("ga4_daily", "dbt_build", "scheduled__2026-11-27", 2)
    assert "dbt_build" in text and "scheduled__2026-11-27" in text and "2회" in text


def test_messages_do_not_contain_secrets_or_content():
    """메시지는 DAG·태스크·건수·테스트 이름만 담는다 (주소, 키, 일기 내용 없음)."""
    text = alerts.format_failure("ga4_daily", "refresh_server_seeds", "run1", 1)
    for forbidden in ("X-Family-Key", "FAMILY_API_KEY", "https://hooks.slack.com", "caption"):
        assert forbidden not in text


def test_send_never_raises_without_a_slack_connection(tmp_path, monkeypatch):
    """Slack 연결이 없어도 예외 없이 False를 돌려주고, 메시지는 notify.log에 남는다."""
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    assert alerts.send("테스트 알림") is False
    assert "테스트 알림" in (tmp_path / "notify.log").read_text(encoding="utf-8")
