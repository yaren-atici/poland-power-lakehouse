# Poland Power Lakehouse

A data platform on Databricks that follows the Polish power grid every day: how much electricity the country used, how much of it came from wind and solar, what it cost, and how the weather drove it.

I built it to learn how a Lakehouse works on a real cloud platform, end to end: ingestion, medallion layers, data quality rules, scheduled jobs and a dashboard. Everything runs on free tools.

## What the data shows

Polish power grid from 1 January to 14 December 2026, 348 days, every day complete.

![Findings](docs/findings.png)

- **More wind and solar means cheaper electricity.** On days when wind and solar covered less than 10% of demand, the average price was 963 PLN/MWh. Above 50% it was 308 PLN/MWh. The correlation between the share and the daily price is -0.59.
- **Solar shapes the day.** On an average day the cheapest hour is 12:00 (402 PLN/MWh), when solar is at its peak, and the most expensive is 19:00 (956 PLN/MWh), right after sunset. The evening price is more than twice the midday price.
- **Negative prices happen at lunchtime in spring.** There were 1340 quarter hours with a negative price, 84% of them between 10:00 and 16:00, and the most in April (390). In November and December there was only one.
- **Solar overtook wind over the year.** Solar covered 14.6% of demand and wind 13.5%. In June solar alone covered 24.9%, in December only 2.4%, which is one reason why December was the most expensive month (1289 PLN/MWh on average).
- **The wind forecast works.** The model is wrong by 1034 MW on average on the last 30 days, compared with 2374 MW for always guessing the average.

These are averages over one year, so they show patterns, not causes. The queries are in `databricks/05_analysis.py`.

## Architecture

```
PSE API ──> GitHub Actions (daily) ──> data/pse/*.json in this repo
                                              │
Open-Meteo API ─────────────────────┐         │
                                    v         v
                     Databricks landing volume (raw JSON)
                                    │
                         Lakeflow pipeline
              bronze (Auto Loader) -> silver (cleaned, expectations) -> gold
                                    │
                 Dashboard and wind forecast (MLflow)
```

A Databricks job runs every morning: it lands the new files, refreshes the pipeline and makes a new wind forecast.

Databricks Free Edition can only reach a short list of websites, and the PSE API is not one of them. That is why a GitHub Actions workflow downloads the PSE reports every morning and commits them to this repo, and Databricks reads them from GitHub.

## Data sources

| Source | What | Frequency |
| --- | --- | --- |
| [PSE](https://api.raporty.pse.pl) report `his-wlk-cal` | demand, wind and solar generation, total generation, cross-border exchange (MW) | every 15 minutes |
| [PSE](https://api.raporty.pse.pl) report `rce-pln` | market price of electricity, RCE (PLN/MWh) | every 15 minutes |
| [Open-Meteo](https://open-meteo.com) | temperature, wind speed at 100 m, solar radiation, cloud cover for Gdańsk, Szczecin, Poznań, Warsaw and Kraków | hourly |

PSE data are public reports of Polskie Sieci Elektroenergetyczne S.A. Weather data by Open-Meteo.com (CC BY 4.0).

## Tables

All tables are in Unity Catalog, catalog `workspace`.

| Layer | Table | Description |
| --- | --- | --- |
| bronze | `pse_generation`, `pse_price`, `weather` | raw files loaded with Auto Loader |
| silver | `generation` | one row per 15 minutes, latest publication only, thermal and other = total generation minus wind and solar |
| silver | `price` | one row per 15 minutes |
| silver | `weather` | one row per place and hour, newest download kept |
| gold | `energy_15min` | generation, demand and price together, share of wind and solar, residual load |
| gold | `daily_summary` | energy per day in MWh, share of wind and solar, average, min and max price, negative price intervals |
| gold | `hourly_profile` | average day by month and hour |
| gold | `hourly_weather_energy` | hourly power data next to the weather |
| gold | `data_quality_daily` | intervals received against intervals expected for every day |
| gold | `wind_forecast` | predicted wind generation for the next two days, made by `03_wind_forecast` |

## Wind forecast

`databricks/03_wind_forecast.py` trains a gradient boosting model (scikit-learn) that predicts wind generation in Poland from the wind speed at 100 m in Gdańsk and Szczecin, the temperature, the hour and the month. It is tested on the last 30 days and compared with a simple baseline that always guesses the average. Parameters and errors are tracked in MLflow. After the test, the model is trained on all data and predicts the next two days from the Open-Meteo forecast.

## Dashboard

`dashboards/poland_power.lvdash.json` is an AI/BI dashboard built on the gold tables: share of wind and solar, prices, generation by source, price by hour and season, wind speed against wind generation, the wind forecast and data completeness. To use it, import the file in Databricks (Dashboards, Create dashboard, Import from file).

## Data quality

The silver tables use Lakeflow expectations. Rows without a timestamp or a value are dropped, and values outside a sensible range (for example demand outside 8 000 to 35 000 MW, or negative wind generation) are counted and shown in the pipeline UI.

`gold.data_quality_daily` checks that every day is complete. A normal day has 96 quarter hours, but the day the clocks move forward has 92 and the day they move back has 100, so the expected number is calculated from the Warsaw time zone.

## Project structure

```
ingest/fetch_pse.py          downloads PSE reports (runs in GitHub Actions)
.github/workflows/           daily download and CI
databricks/00_setup.py       schemas and the landing volume
databricks/01_land_pse.py    copies new PSE files from GitHub to the volume
databricks/02_land_weather.py downloads weather to the volume
databricks/03_wind_forecast.py wind forecast with scikit-learn and MLflow
databricks/04_create_job.py  creates the daily job with the Databricks SDK
databricks/05_analysis.py    SQL analysis behind the findings above
databricks.yml, resources/   the same pipeline and job as a Databricks Asset Bundle
docs/                        images for this README
pipeline/                    Lakeflow pipeline: bronze, silver, gold
dashboards/                  AI/BI dashboard
tests/                       pytest tests for the download script and the pipeline logic
```

## Asset Bundle

`databricks.yml` and `resources/` describe the pipeline and the daily job as code, so the whole setup can be deployed to another workspace with the Databricks CLI:

```
databricks bundle validate
databricks bundle deploy -t dev
```

The `dev` target runs in development mode, so the job schedule is paused and the names get a prefix. `04_create_job.py` does the same for the job from inside a notebook.

## Run it yourself

1. Create a free Databricks account (Free Edition) and add this repo as a Git folder.
2. Run `databricks/00_setup`, then `01_land_pse` and `02_land_weather`.
3. Create a Lakeflow pipeline called `poland-power-pipeline` with the files in `pipeline/` as source code and run it.
4. Run `03_wind_forecast`.
5. Run `04_create_job` with the pipeline id to create the daily job `poland-power-daily`.
6. Import the dashboard from `dashboards/`.

To download PSE data locally:

```
pip install -r requirements.txt
python ingest/fetch_pse.py 2026-12-01 2026-12-14
```

Tests (the pipeline tests need Java 17):

```
pip install -r requirements-dev.txt
python -m pytest -q
```

## Roadmap

- [x] Daily download of PSE data with GitHub Actions, backfill of 2026
- [x] Landing volume and weather download
- [x] Lakeflow pipeline with bronze, silver and gold tables and expectations
- [x] Daily Databricks job
- [x] Dashboard
- [x] Wind generation forecast from the weather
- [x] Analysis of the first year and Asset Bundle
- [ ] Use the wind forecast as a feature for a price forecast
