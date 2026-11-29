#!/usr/bin/env python3
"""서버 일기/반응 데이터를 받아 dbt seed CSV 세 개를 덮어쓴다.

  seeds/seed_server_diaries.csv   (diary_id, author_id, diary_date)
  seeds/seed_server_reactions.csv (diary_id, reactor_id)
  seeds/seed_server_meta.csv      (refreshed_at: 이 스크립트가 서버에서 받은 시각, KST)

사용법 (analytics_ga4 폴더에서):
  python3 scripts/refresh_server_seeds.py
  dbt seed --full-refresh && dbt build

설정 (환경 변수 또는 저장소 루트의 .env 파일. 값은 화면에 출력하지 않는다):
  FAMILY_SERVER_URL  서버 주소 (기본값 없음)
  FAMILY_API_KEY     서버 API 키 (기본값 없음)

일기 본문(caption)과 사진 경로는 읽지만 저장하지 않는다.
"""
import csv
import json
import os
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent          # analytics_ga4/
SEEDS = ROOT / "seeds"
DAYS = 400  # 서버가 날짜 단위로 최대 이만큼의 날짜를 한 번에 돌려준다


def load_dotenv() -> None:
    """저장소 루트의 .env (KEY=VALUE 줄)를 읽는다. 이미 있는 환경 변수는 덮어쓰지 않는다."""
    env_file = ROOT.parent / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"{name} 가 설정되지 않았어요. 환경 변수나 저장소 루트의 .env 를 확인하세요 (.env.example 참고).")
    return value


def fetch_feed(base: str, key: str) -> list:
    req = urllib.request.Request(
        f"{base.rstrip('/')}/api/v1/diary/feed?days={DAYS}",
        headers={"X-Family-Key": key, "User-Agent": "seed-refresh"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.load(resp)
    if data.get("has_more"):
        sys.exit(f"days={DAYS} 로도 다 못 받았어요(has_more=true). DAYS 를 늘려야 해요.")
    return data["feed"]


def count_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open(encoding="utf-8") as f:
        return max(sum(1 for _ in f) - 1, 0)


def write_csv(path: Path, header: list, rows: list) -> None:
    tmp = path.with_suffix(".csv.tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    tmp.replace(path)


def main() -> None:
    load_dotenv()
    base = require_env("FAMILY_SERVER_URL")
    feed = fetch_feed(base, require_env("FAMILY_API_KEY"))

    diaries = sorted({(d["diary_id"], d["user_id"], d["date_str"]) for d in feed},
                     key=lambda r: (r[2], r[0]))
    reactions = sorted({(d["diary_id"], r["user_id"])
                        for d in feed for r in d.get("reactions", [])})

    d_path = SEEDS / "seed_server_diaries.csv"
    r_path = SEEDS / "seed_server_reactions.csv"
    old_d, old_r = count_rows(d_path), count_rows(r_path)

    if not diaries:
        sys.exit("받은 일기가 0건이에요. 기존 CSV 는 그대로 두었어요.")
    if len(diaries) < old_d:
        sys.exit(f"일기가 {old_d}건 → {len(diaries)}건으로 줄었어요. 이상해서 CSV 를 바꾸지 않았어요.")

    write_csv(d_path, ["diary_id", "author_id", "diary_date"], diaries)
    write_csv(r_path, ["diary_id", "reactor_id"], reactions)

    # 받은 시각을 한 줄 남긴다. dbt 신선도 테스트(tests/assert_server_seed_is_fresh.sql)가 이 값을 본다.
    refreshed_at = datetime.now(timezone(timedelta(hours=9))).isoformat(timespec="seconds")
    write_csv(SEEDS / "seed_server_meta.csv", ["refreshed_at"], [[refreshed_at]])

    print(f"일기   {old_d} → {len(diaries)}건 (기간 {diaries[0][2]} ~ {diaries[-1][2]})")
    print(f"반응   {old_r} → {len(reactions)}건")
    print(f"받은 시각 {refreshed_at}")
    print("다음: dbt seed --full-refresh && dbt build")


if __name__ == "__main__":
    main()
