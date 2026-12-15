# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Analysis
# MAGIC Questions I wanted to answer with the gold tables. Run it after the pipeline, every cell is plain SQL.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Is electricity cheaper on days with more wind and solar?
# MAGIC Days are grouped by how much of the demand wind and solar covered.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   floor(wind_solar_share * 10) * 10 AS wind_solar_pct_from,
# MAGIC   count(*) AS days,
# MAGIC   round(avg(avg_price_pln_mwh)) AS avg_price_pln_mwh
# MAGIC FROM workspace.gold.daily_summary
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT round(corr(wind_solar_share, avg_price_pln_mwh), 2) AS correlation
# MAGIC FROM workspace.gold.daily_summary

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What does an average day look like?
# MAGIC Price, solar generation and demand by hour (Warsaw time).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   hour_local,
# MAGIC   round(avg(avg_price_pln_mwh)) AS avg_price_pln_mwh,
# MAGIC   round(avg(avg_solar_mw)) AS avg_solar_mw,
# MAGIC   round(avg(avg_demand_mw)) AS avg_demand_mw
# MAGIC FROM workspace.gold.hourly_profile
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. When is the price negative?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   hour(interval_start_local) AS hour_local,
# MAGIC   count(*) AS negative_quarter_hours
# MAGIC FROM workspace.gold.energy_15min
# MAGIC WHERE price_pln_mwh < 0
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Month by month: wind, solar and price

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   date_trunc('MONTH', business_date) AS month,
# MAGIC   round(sum(wind_mwh) / sum(demand_mwh) * 100, 1) AS wind_pct,
# MAGIC   round(sum(solar_mwh) / sum(demand_mwh) * 100, 1) AS solar_pct,
# MAGIC   round(avg(avg_price_pln_mwh)) AS avg_price_pln_mwh,
# MAGIC   sum(negative_price_intervals) AS negative_quarter_hours
# MAGIC FROM workspace.gold.daily_summary
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Records

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   max_by(business_date, wind_solar_share) AS greenest_day,
# MAGIC   round(max(wind_solar_share) * 100, 1) AS greenest_day_pct,
# MAGIC   min_by(business_date, wind_solar_share) AS least_green_day,
# MAGIC   round(min(wind_solar_share) * 100, 1) AS least_green_day_pct,
# MAGIC   round(min(min_price_pln_mwh)) AS lowest_price,
# MAGIC   round(max(max_price_pln_mwh)) AS highest_price
# MAGIC FROM workspace.gold.daily_summary
