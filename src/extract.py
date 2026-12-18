import random
import shutil
import time

import requests

import config
from log_setup import get_logger

log = get_logger("extract")

# bu statuslarda yeniden cehd edilir; qalan 4xx (meselen 404) bas vermeyen xetadir
RETRY_STATUSES = {429, 500, 502, 503, 504}


def backoff_delay(attempt):
    # eksponensial artim, tavan MAX_DELAY, "full jitter": 0-dan hedde qeder tesadufi
    ceiling = min(config.MAX_DELAY, config.BASE_DELAY * 2 ** (attempt - 1))
    return random.uniform(0, ceiling)


def fetch_page(session, day, page):
    params = {"date": day, "page": page, "per_page": config.PER_PAGE}
    for attempt in range(1, config.MAX_ATTEMPTS + 1):
        log.info("REQUEST day=%s page=%s attempt=%s", day, page, attempt)
        try:
            resp = session.get(config.BASE_URL, params=params, timeout=config.TIMEOUT)
        except (requests.Timeout, requests.ConnectionError) as exc:
            log.warning("RESPONSE status=error day=%s page=%s attempt=%s error=%s", day, page, attempt, type(exc).__name__)
            wait = backoff_delay(attempt)
            reason = type(exc).__name__
        else:
            if resp.status_code == 200:
                log.info("RESPONSE status=200 day=%s page=%s attempt=%s bytes=%s", day, page, attempt, len(resp.content))
                return resp
            log.warning("RESPONSE status=%s day=%s page=%s attempt=%s", resp.status_code, day, page, attempt)
            if resp.status_code not in RETRY_STATUSES:
                raise RuntimeError(f"Yeniden cehd edilmeyen status {resp.status_code}: day={day} page={page}")
            retry_after = resp.headers.get("Retry-After")
            if retry_after is not None:
                # server gozleme vaxti deyibse, ondan az gozlemirik; ustune kicik jitter
                wait = float(retry_after) + random.uniform(0, 1)
                reason = f"http_{resp.status_code}_retry_after"
            else:
                wait = backoff_delay(attempt)
                reason = f"http_{resp.status_code}"
        if attempt == config.MAX_ATTEMPTS:
            log.error("GIVEUP day=%s page=%s attempts=%s", day, page, attempt)
            raise RuntimeError(f"{config.MAX_ATTEMPTS} cehdden sonra alinmadi: day={day} page={page}")
        log.warning("RETRY day=%s page=%s attempt=%s reason=%s wait=%.2f", day, page, attempt, reason, wait)
        time.sleep(wait)


def iter_pages(day, session=None):
    # generator: sehifeleri birbasa oxuyur, sonuncu sehife per_page-den azdir
    session = session or requests.Session()
    page = 1
    while True:
        resp = fetch_page(session, day, page)
        items = resp.json()["items"]
        yield page, resp.content, len(items)
        if len(items) < config.PER_PAGE:
            return
        page += 1


def extract_day(day):
    out_dir = config.BRONZE / day
    # yeniden isleyende kohne sehifeler qalmasin
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    pages, rows = 0, 0
    with requests.Session() as session:
        for page, raw, n in iter_pages(day, session):
            (out_dir / f"page_{page}.json").write_bytes(raw)
            pages += 1
            rows += n
    log.info("EXTRACT_DONE day=%s pages=%s rows=%s", day, pages, rows)
    return {"day": day, "pages": pages, "rows": rows}


if __name__ == "__main__":
    import logging
    import sys

    logging.getLogger("extract").addHandler(logging.StreamHandler())
    print(extract_day(sys.argv[1]))
