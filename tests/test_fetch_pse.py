import json
from datetime import date

from ingest import fetch_pse


class FakeResponse:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self.body


def test_days_between():
    days = fetch_pse.days_between(date(2026, 12, 30), date(2027, 1, 2))
    assert [d.isoformat() for d in days] == [
        "2026-12-30", "2026-12-31", "2027-01-01", "2027-01-02",
    ]


def test_fetch_report_follows_pages(monkeypatch):
    pages = {
        "first": {"value": [{"period": "00:00 - 00:15"}], "nextLink": "second"},
        "second": {"value": [{"period": "00:15 - 00:30"}]},
    }
    calls = []

    def fake_get(url, timeout):
        calls.append(url)
        key = "first" if len(calls) == 1 else url
        return FakeResponse(pages[key])

    monkeypatch.setattr(fetch_pse.requests, "get", fake_get)
    rows = fetch_pse.fetch_report("rce-pln", date(2026, 12, 14))

    assert len(rows) == 2
    assert "business_date eq '2026-12-14'" in calls[0]


def test_save_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(fetch_pse, "DATA_DIR", tmp_path)
    rows = [{"rce_pln": 785.42}]
    path = fetch_pse.save_rows("rce-pln", date(2026, 12, 14), rows)

    assert path == tmp_path / "rce-pln" / "2026" / "2026-12-14.json"
    assert json.loads(path.read_text()) == rows
