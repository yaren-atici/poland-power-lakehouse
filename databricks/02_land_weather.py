# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Land weather files
# MAGIC Hourly weather from Open-Meteo for five places in Poland.
# MAGIC With `start_date` and `end_date` it downloads history from the archive, otherwise the last days.

# COMMAND ----------

import json
import os
from datetime import datetime, timezone

import requests

dbutils.widgets.text("past_days", "7")
dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")
PAST_DAYS = int(dbutils.widgets.get("past_days"))
START_DATE = dbutils.widgets.get("start_date")
END_DATE = dbutils.widgets.get("end_date")

LANDING = "/Volumes/workspace/landing/raw/weather"

PLACES = {
    "gdansk": (54.35, 18.65),
    "szczecin": (53.43, 14.55),
    "poznan": (52.41, 16.93),
    "warsaw": (52.23, 21.01),
    "krakow": (50.06, 19.94),
}

VARIABLES = "temperature_2m,wind_speed_100m,shortwave_radiation,cloud_cover"

# COMMAND ----------

def weather_url(lat, lon):
    if START_DATE and END_DATE:
        return (
            "https://archive-api.open-meteo.com/v1/archive"
            f"?latitude={lat}&longitude={lon}&hourly={VARIABLES}"
            f"&start_date={START_DATE}&end_date={END_DATE}&timezone=UTC"
        )
    return (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}&hourly={VARIABLES}"
        f"&past_days={PAST_DAYS}&forecast_days=2&timezone=UTC"
    )

# COMMAND ----------

os.makedirs(LANDING, exist_ok=True)
run_time = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

for place, (lat, lon) in PLACES.items():
    response = requests.get(weather_url(lat, lon), timeout=60)
    response.raise_for_status()
    body = response.json()
    body["place"] = place
    body["fetched_at"] = run_time

    path = f"{LANDING}/{place}_{run_time}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(body, f)
    print(f"landed {path} ({len(body['hourly']['time'])} hours)")
