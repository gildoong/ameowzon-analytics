"""알림 메시지를 만들고 보낸다.

- 메시지 만들기는 순수 함수라서 Airflow 없이 테스트할 수 있다.
- 보내기는 Slack Incoming Webhook을 쓴다. 주소는 Airflow Connection(slack_webhook)에만 있고
  코드나 git에는 없다. 연결이 없거나 Slack이 응답하지 않아도 파이프라인은 멈추지 않는다.
- 메시지에는 일기 내용, 서버 주소, 키를 넣지 않는다. DAG·태스크 이름, 날짜, 건수, 테스트 이름만 담는다.
"""
import logging
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

log = logging.getLogger(__name__)

SLACK_CONN_ID = "slack_webhook"
UI_URL = os.environ.get("AIRFLOW_UI_URL", "http://localhost:8091")


def format_failure(dag_id: str, task_id: str, run_id: str, try_number: int) -> str:
    return (
        f"❌ {dag_id} 실패\n"
        f"• 태스크: {task_id} (시도 {try_number}회)\n"
        f"• 실행: {run_id}\n"
        f"• 확인: {UI_URL} 에서 해당 태스크 로그를 보세요"
    )


def format_warnings(summary: dict) -> str:
    lines = [f"⚠️ ga4_daily: dbt 경고 {summary['warn']}건 (오류 {summary['error']}건)"]
    for item in summary["warnings"]:
        failures = item.get("failures")
        suffix = f" — {failures}행" if failures is not None else ""
        lines.append(f"• {item['name']}{suffix}")
    return "\n".join(lines)


def format_daily(summary: dict | None) -> str:
    """하루 한 번 보내는 결과. summary가 없으면 dbt 단계까지 가지 못한 것이다."""
    if summary is None:
        return "❌ ga4_daily: 파이프라인이 끝까지 가지 못했어요. 실패한 태스크 알림과 Airflow 화면을 확인하세요."
    icon = "⚠️" if summary["warn"] else "✅"
    return (
        f"{icon} ga4_daily 완료 | PASS {summary['ok']} / WARN {summary['warn']} / ERROR {summary['error']} "
        f"({summary['elapsed_seconds']}초)"
    )


def _append_log(text: str) -> None:
    """Slack과 별개로 .airflow/notify.log에도 남긴다 (Slack을 못 보냈을 때 확인용)."""
    home = Path(os.environ.get("AIRFLOW_HOME", "."))
    stamp = datetime.now(ZoneInfo("Asia/Seoul")).strftime("%Y-%m-%d %H:%M:%S")
    try:
        with open(home / "notify.log", "a", encoding="utf-8") as f:
            f.write(f"[{stamp} KST] " + text.replace("\n", " / ") + "\n")
    except OSError:
        pass


def send(text: str) -> bool:
    """알림을 보낸다. 보냈으면 True. 어떤 이유로든 실패하면 예외 없이 False.

    실패 이유는 종류만 로그에 남긴다 (예외 문구에 주소가 들어갈 수 있어서).
    """
    _append_log(text)
    try:
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

        SlackWebhookHook(slack_webhook_conn_id=SLACK_CONN_ID).send(text=text)
        return True
    except Exception as exc:  # noqa: BLE001 - 알림 실패가 파이프라인을 멈추면 안 된다
        log.warning("Slack 알림을 보내지 못했습니다 (%s). notify.log에는 남겼습니다.", type(exc).__name__)
        return False
