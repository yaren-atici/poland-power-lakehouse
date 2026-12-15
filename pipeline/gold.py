from pyspark import pipelines as dp
from pyspark.sql import functions as F

NORTH = ["gdansk", "szczecin"]


@dp.materialized_view(
    name="workspace.gold.energy_15min",
    comment="Demand, generation mix and price together, one row per 15 minutes",
)
def energy_15min():
    gen = spark.read.table("workspace.silver.generation")
    price = spark.read.table("workspace.silver.price").select("interval_start_utc", "price_pln_mwh")
    return (
        gen.join(price, "interval_start_utc", "left")
        .withColumn("wind_solar_share", (F.col("wind_mw") + F.col("solar_mw")) / F.col("demand_mw"))
        .withColumn("residual_load_mw", F.col("demand_mw") - F.col("wind_mw") - F.col("solar_mw"))
    )


@dp.materialized_view(
    name="workspace.gold.daily_summary",
    comment="One row per day: energy in MWh, share of wind and solar, and prices",
)
def daily_summary():
    df = spark.read.table("workspace.gold.energy_15min")
    return (
        df.groupBy("business_date")
        .agg(
            F.count("*").alias("intervals"),
            (F.sum("demand_mw") * 0.25).alias("demand_mwh"),
            (F.sum("wind_mw") * 0.25).alias("wind_mwh"),
            (F.sum("solar_mw") * 0.25).alias("solar_mwh"),
            (F.sum("thermal_other_mw") * 0.25).alias("thermal_other_mwh"),
            F.avg("price_pln_mwh").alias("avg_price_pln_mwh"),
            F.min("price_pln_mwh").alias("min_price_pln_mwh"),
            F.max("price_pln_mwh").alias("max_price_pln_mwh"),
            F.sum(F.when(F.col("price_pln_mwh") < 0, 1).otherwise(0)).alias("negative_price_intervals"),
            F.min_by("interval_start_local", "price_pln_mwh").alias("cheapest_interval_local"),
        )
        .withColumn("wind_solar_share", (F.col("wind_mwh") + F.col("solar_mwh")) / F.col("demand_mwh"))
    )


@dp.materialized_view(
    name="workspace.gold.hourly_profile",
    comment="Average day by month and local hour: price and share of wind and solar",
)
def hourly_profile():
    df = spark.read.table("workspace.gold.energy_15min")
    return (
        df.withColumn("month", F.date_trunc("month", "business_date").cast("date"))
        .withColumn("hour_local", F.hour("interval_start_local"))
        .groupBy("month", "hour_local")
        .agg(
            F.avg("price_pln_mwh").alias("avg_price_pln_mwh"),
            F.avg("wind_solar_share").alias("avg_wind_solar_share"),
            F.avg("demand_mw").alias("avg_demand_mw"),
            F.avg("solar_mw").alias("avg_solar_mw"),
            F.avg("wind_mw").alias("avg_wind_mw"),
        )
    )


@dp.materialized_view(
    name="workspace.gold.hourly_weather_energy",
    comment="Hourly power data next to the weather: wind speed in the north and average sunshine",
)
def hourly_weather_energy():
    energy = (
        spark.read.table("workspace.gold.energy_15min")
        .withColumn("hour_utc", F.date_trunc("hour", "interval_start_utc"))
        .groupBy("hour_utc")
        .agg(
            F.avg("wind_mw").alias("wind_mw"),
            F.avg("solar_mw").alias("solar_mw"),
            F.avg("demand_mw").alias("demand_mw"),
            F.avg("price_pln_mwh").alias("price_pln_mwh"),
        )
    )
    weather = spark.read.table("workspace.silver.weather").filter(~F.col("is_forecast"))
    by_hour = weather.groupBy("hour_utc").agg(
        F.avg(F.when(F.col("place").isin(NORTH), F.col("wind_speed_100m_kmh"))).alias("north_wind_speed_kmh"),
        F.avg("radiation_wm2").alias("avg_radiation_wm2"),
        F.avg("temperature_c").alias("avg_temperature_c"),
        F.avg("cloud_cover_pct").alias("avg_cloud_cover_pct"),
    )
    return energy.join(by_hour, "hour_utc", "inner")


@dp.materialized_view(
    name="workspace.gold.data_quality_daily",
    comment="How complete every day is: intervals received against intervals expected",
)
def data_quality_daily():
    gen = spark.read.table("workspace.silver.generation").groupBy("business_date").agg(
        F.count("*").alias("generation_intervals")
    )
    price = spark.read.table("workspace.silver.price").groupBy("business_date").agg(
        F.count("*").alias("price_intervals")
    )
    day_start = F.to_utc_timestamp(F.col("business_date").cast("timestamp"), "Europe/Warsaw")
    next_day_start = F.to_utc_timestamp(F.date_add("business_date", 1).cast("timestamp"), "Europe/Warsaw")
    expected = ((F.unix_timestamp(next_day_start) - F.unix_timestamp(day_start)) / 900).cast("int")
    return (
        gen.join(price, "business_date", "full")
        .withColumn("expected_intervals", expected)
        .withColumn(
            "is_complete",
            (F.col("generation_intervals") == F.col("expected_intervals"))
            & (F.col("price_intervals") == F.col("expected_intervals")),
        )
    )
