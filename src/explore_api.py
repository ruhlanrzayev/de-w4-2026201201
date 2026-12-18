import json
import sys
import time
from collections import Counter

import requests

import config


def main():
    day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-03"
    statuses = Counter()
    retry_after = set()
    pages, rows = 0, 0
    page = 1
    # her sehife ucun 200 gelene qeder tekrar sorgu gonderilir, butun statuslar sayilir
    while True:
        while True:
            r = requests.get(config.BASE_URL, params={"date": day, "page": page, "per_page": config.PER_PAGE}, timeout=config.TIMEOUT)
            statuses[r.status_code] += 1
            if "Retry-After" in r.headers:
                retry_after.add(r.headers["Retry-After"])
            if r.status_code == 200:
                break
            time.sleep(0.3)
        n = len(r.json()["items"])
        rows += n
        pages += 1
        if n < config.PER_PAGE:
            break
        page += 1
    wrong = requests.get(config.BASE_URL.replace("readings", "other"), timeout=config.TIMEOUT).status_code
    statuses[wrong] += 1
    info = {
        "day": day,
        "per_page": config.PER_PAGE,
        "pages_with_data": pages,
        "rows": rows,
        "statuses": dict(statuses),
        "retry_after_values": sorted(retry_after),
        "wrong_path_status": wrong,
    }
    config.RESULTS.mkdir(exist_ok=True)
    (config.RESULTS / "api_explore.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
    print(json.dumps(info, indent=2))


if __name__ == "__main__":
    main()
