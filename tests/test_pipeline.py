import builtins
import importlib
import json
import sys
from datetime import datetime, timedelta

import pytest

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def pse_rows(day, intervals, utc_offset_hours):
    start = datetime.fromisoformat(day) - timedelta(hours=utc_offset_hours)
    generation, price = [], []
    for i in range(intervals):
        end_utc = start + timedelta(minutes=15 * (i + 1))
        end_local = end_utc + timedelta(hours=utc_offset_hours)
        common = {
            "dtime": end_local.strftime("%Y-%m-%d %H:%M:%S"),
            "dtime_utc": end_utc.strftime("%Y-%m-%d %H:%M:%S"),
            "business_date": day,
        }
        for published, demand in [("2026-03-30 01:00:00.000", 17000.0), ("2026-03-30 02:00:00.000", 17100.0)]:
            generation.append({
                **common, "jg": 12000.0, "jnwrb": 6000.0, "pv": 1000.0, "wi": 2000.0,
                "demand": demand, "swm_p": -500.0, "swm_np": 50.0, "publication_ts_utc": published,
            })
        price.append({**common, "rce_pln": -10.0 if i == 5 else 400.0,
                      "publication_ts_utc": "2026-03-27 12:00:00.000"})
    return generation, price


@pytest.fixture(scope="module")
def tables(spark):
    gen, price = pse_rows("2026-01-15", 96, 1)
    hours = [(datetime(2026, 1, 14, 23) + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in range(24)]
    weather = [
        json.dumps({
            "place": place, "fetched_at": "20260116T060000",
            "hourly": {"time": hours, "temperature_2m": [1.0] * 24, "wind_speed_100m": [30.0] * 24,
                       "shortwave_radiation": [50.0] * 24, "cloud_cover": [80] * 24},
        })
        for place in ["gdansk", "szczecin", "warsaw"]
    ]
    frames = {
        "workspace.bronze.pse_generation": spark.createDataFrame(gen),
        "workspace.bronze.pse_price": spark.createDataFrame(price),
        "workspace.bronze.weather": spark.read.json(spark.sparkContext.parallelize(weather)),
    }

    class Reader:
        def table(self, name):
            return frames[name]

    builtins.spark = type("FakeSpark", (), {"read": Reader()})()
    sys.path.insert(0, str(ROOT / "pipeline"))
    for module in ["silver", "gold"]:
        importlib.import_module(module)

    order = [
        "workspace.silver.generation", "workspace.silver.price", "workspace.silver.weather",
        "workspace.gold.energy_15min", "workspace.gold.daily_summary",
        "workspace.gold.hourly_weather_energy", "workspace.gold.data_quality_daily",
    ]
    for name in order:
        frames[name] = sys.modules["pyspark.pipelines"].TABLES[name]()
    return frames


def test_generation_keeps_latest_publication(tables):
    gen = tables["workspace.silver.generation"]
    assert gen.count() == 96
    assert {r.demand_mw for r in gen.select("demand_mw").collect()} == {17100.0}


def test_generation_interval_start(tables):
    first = (
        tables["workspace.silver.generation"]
        .orderBy("interval_start_utc")
        .selectExpr("CAST(interval_start_utc AS STRING) AS utc", "CAST(interval_start_local AS STRING) AS local", "thermal_other_mw")
        .first()
    )
    assert first.utc == "2026-01-14 23:00:00"
    assert first.local == "2026-01-15 00:00:00"
    assert first.thermal_other_mw == 15000.0


def test_daily_summary(tables):
    day = tables["workspace.gold.daily_summary"].first()
    assert day.intervals == 96
    assert day.demand_mwh == 17100.0 * 24
    assert day.negative_price_intervals == 1
    assert round(day.wind_solar_share, 4) == round(3000 / 17100, 4)


def test_local_time_on_the_day_clocks_go_back(spark):
    import silver
    rows, _ = pse_rows("2026-10-25", 100, 2)
    for row in rows:
        if "02:" in row["dtime"]:
            row["dtime"] = row["dtime"].replace(":00", ":00a")
    frames = {"workspace.bronze.pse_generation": spark.createDataFrame(rows)}

    class Reader:
        def table(self, name):
            return frames[name]

    builtins.spark = type("FakeSpark", (), {"read": Reader()})()
    gen = silver.generation()
    assert gen.count() == 100
    assert gen.filter("interval_start_local IS NULL").count() == 0
    assert gen.select("interval_start_local").distinct().count() == 96


def test_data_quality_counts_expected_intervals(tables):
    row = tables["workspace.gold.data_quality_daily"].first()
    assert row.expected_intervals == 96
    assert row.is_complete


def test_weather_joined_by_hour(tables):
    joined = tables["workspace.gold.hourly_weather_energy"]
    assert joined.count() == 24
    assert joined.first().north_wind_speed_kmh == 30.0
