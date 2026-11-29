"""dbt가 남기는 target/run_results.json을 읽어서 결과를 요약한다.

순수 함수라서 Airflow 없이 테스트할 수 있다.
"""
import json
from collections import Counter
from pathlib import Path

# dbt build의 상태값: 모델·seed는 success, 테스트는 pass / warn / fail, 그 밖에 error / skipped
OK_STATUSES = {"success", "pass"}
ERROR_STATUSES = {"error", "fail"}


def _name(unique_id: str) -> str:
    """test.analytics_ga4.assert_x.hash → assert_x"""
    parts = unique_id.split(".")
    return parts[2] if len(parts) > 2 else unique_id


def summarize_run_results(path) -> dict:
    """run_results.json → {total, ok, warn, error, skipped, warnings:[{name, failures}], errors:[...]}"""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    counts = Counter()
    warnings, errors = [], []

    for result in data.get("results", []):
        status = result.get("status")
        item = {"name": _name(result.get("unique_id", "")), "failures": result.get("failures")}
        if status in OK_STATUSES:
            counts["ok"] += 1
        elif status == "warn":
            counts["warn"] += 1
            warnings.append(item)
        elif status in ERROR_STATUSES:
            counts["error"] += 1
            errors.append(item)
        else:
            counts["skipped"] += 1

    return {
        "total": sum(counts.values()),
        "ok": counts["ok"],
        "warn": counts["warn"],
        "error": counts["error"],
        "skipped": counts["skipped"],
        "warnings": warnings,
        "errors": errors,
        "elapsed_seconds": round(float(data.get("elapsed_time") or 0)),
    }
