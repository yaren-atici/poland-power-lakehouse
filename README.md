# Poland Power Lakehouse

A data platform that follows the Polish power grid every day: where the electricity came from, how green it was, and when it was cheapest.

Work in progress.

## How the data flows

1. A GitHub Actions workflow downloads yesterday's reports from the PSE API every morning and saves them in `data/pse/`.
2. Databricks reads the files and builds bronze, silver and gold tables.

## Data sources

- PSE (Polskie Sieci Elektroenergetyczne), https://api.raporty.pse.pl: demand, wind and solar generation, and the market price, every 15 minutes.
- Open-Meteo, https://open-meteo.com: weather data.

## Run locally

```
pip install -r requirements.txt
python ingest/fetch_pse.py 2026-12-01 2026-12-14
python -m pytest -q
```
