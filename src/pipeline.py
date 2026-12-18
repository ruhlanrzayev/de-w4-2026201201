import datetime as dt
import sys

from extract import extract_day
from load import load_day
from log_setup import get_logger
from transform import transform_day

log = get_logger("pipeline", console=True)


def run_day(day):
    log.info("PIPELINE_START day=%s", day)
    extract_day(day)
    transform_day(day)
    result = load_day(day)
    log.info("PIPELINE_END day=%s", day)
    return result


def days(start, end):
    d = dt.date.fromisoformat(start)
    stop = dt.date.fromisoformat(end)
    while d <= stop:
        yield d.isoformat()
        d += dt.timedelta(days=1)


if __name__ == "__main__":
    first = sys.argv[1]
    last = sys.argv[2] if len(sys.argv) > 2 else first
    for day in days(first, last):
        print(run_day(day))
