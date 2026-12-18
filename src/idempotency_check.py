import json
import sys

from config import RESULTS
from load import connect
from pipeline import run_day


def snapshot():
    with connect() as conn:
        count = conn.execute("SELECT COUNT(*) FROM gold_air_quality").fetchone()[0]
        checksum = conn.execute(
            "SELECT ROUND(SUM(avg_temp_c), 4), ROUND(SUM(max_pm25), 4), SUM(hours_pm25_over_35) FROM gold_air_quality"
        ).fetchone()
    return {"count": count, "checksum": list(checksum)}


def main():
    day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-03"
    before = snapshot()
    run_day(day)
    first = snapshot()
    run_day(day)
    second = snapshot()
    print("Evvel         :", before)
    print("1-ci isletme  :", first)
    print("2-ci isletme  :", second)
    ok = first == second
    print("Eyni gun 2 defe isledildi, netice deyismedi:", ok)
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "idempotency.json").write_text(
        json.dumps({"day": day, "before": before, "after_first": first, "after_second": second, "idempotent": ok}, indent=2),
        encoding="utf-8",
    )
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
