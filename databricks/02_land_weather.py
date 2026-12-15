# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Land weather files
# MAGIC Downloads hourly weather from Open-Meteo for a few places in Poland and saves
# MAGIC one JSON file per run in the landing volume. Each run covers the last days,
# MAGIC so the pipeline can keep the newest value for every hour.

# COMMAND ----------

import json
import os
from datetime import datetime, timezone

import requests

dbutils.widgets.text("past_days", "7")
PAST_DAYS = int(dbutils.widgets.get("past_days"))

LANDING = "/Volumes/workspace/landing/raw/weather"

# wind farms are mostly in the north, solar farms more in the centre and south
PLACES = {
    "gdansk": (54.35, 18.65),
    "szczecin": (53.43, 14.55),
    "poznan": (52.41, 16.93),
    "warsaw": (52.23, 21.01),
    "krakow": (50.06, 19.94),
}

VARIABLES = "temperature_2m,wind_speed_100m,shortwave_radiation,cloud_cover"

# COMMAND ----------

os.makedirs(LANDING, exist_ok=True)
run_time = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

for place, (lat, lon) in PLACES.items():
    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}&hourly={VARIABLES}"
        f"&past_days={PAST_DAYS}&forecast_days=2&timezone=UTC"
    )
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    body = response.json()
    body["place"] = place
    body["fetched_at"] = run_time

    path = f"{LANDING}/{place}_{run_time}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(body, f)
    print(f"landed {path} ({len(body['hourly']['time'])} hours)")
