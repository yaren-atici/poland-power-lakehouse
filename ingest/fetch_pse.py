"""Download daily reports from the PSE API and save them as JSON files.

Usage:
    python ingest/fetch_pse.py                         # yesterday
    python ingest/fetch_pse.py 2026-12-01 2026-12-14   # a range of days
"""

import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

BASE_URL = "https://api.raporty.pse.pl/api"

# his-wlk-cal: demand and generation (wind, solar, thermal) every 15 minutes
# rce-pln: market price of electricity in PLN/MWh every 15 minutes
REPORTS = ["his-wlk-cal", "rce-pln"]

DATA_DIR = Path(__file__).resolve().parent.parent / "data" / "pse"


def yesterday():
    today = datetime.now(ZoneInfo("Europe/Warsaw")).date()
    return today - timedelta(days=1)


def days_between(start, end):
    days = []
    day = start
    while day <= end:
        days.append(day)
        day += timedelta(days=1)
    return days


def fetch_report(report, day):
    url = f"{BASE_URL}/{report}?$filter=business_date eq '{day.isoformat()}'"
    rows = []
    # the API returns pages, so we follow nextLink until there is none
    while url:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        body = response.json()
        rows.extend(body.get("value", []))
        url = body.get("nextLink")
    return rows


def save_rows(report, day, rows):
    folder = DATA_DIR / report / str(day.year)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{day.isoformat()}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=1)
    return path


def main(args):
    if len(args) == 2:
        start = date.fromisoformat(args[0])
        end = date.fromisoformat(args[1])
    elif len(args) == 1:
        start = end = date.fromisoformat(args[0])
    else:
        start = end = yesterday()

    failed = False
    for day in days_between(start, end):
        for report in REPORTS:
            rows = fetch_report(report, day)
            if not rows:
                # data is published the next morning, so an empty day is a problem
                print(f"{report} {day}: no rows")
                failed = True
                continue
            path = save_rows(report, day, rows)
            print(f"{report} {day}: {len(rows)} rows -> {path.name}")

    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main(sys.argv[1:])
