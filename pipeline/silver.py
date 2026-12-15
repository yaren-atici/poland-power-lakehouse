from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


def latest_publication(df, key):
    newest_first = Window.partitionBy(key).orderBy(F.col("publication_ts_utc").desc())
    return (
        df.withColumn("_rank", F.row_number().over(newest_first))
        .filter("_rank = 1")
        .drop("_rank")
    )


@dp.materialized_view(
    name="workspace.silver.generation",
    comment="Demand and generation of the Polish power system in MW, one row per 15 minutes",
)
@dp.expect_or_drop("has_interval", "interval_start_utc IS NOT NULL")
@dp.expect("has_local_time", "interval_start_local IS NOT NULL")
@dp.expect_or_drop("demand_present", "demand_mw IS NOT NULL")
@dp.expect("demand_in_range", "demand_mw BETWEEN 8000 AND 35000")
@dp.expect("wind_not_negative", "wind_mw >= 0")
@dp.expect("solar_not_negative", "solar_mw >= 0")
@dp.expect("generation_present", "generation_mw IS NOT NULL")
def generation():
    raw = latest_publication(spark.read.table("workspace.bronze.pse_generation"), "dtime_utc")
    interval_end = F.to_timestamp("dtime_utc")
    return (
        raw.select(
            (interval_end - F.expr("INTERVAL 15 MINUTES")).alias("interval_start_utc"),
            F.to_date("business_date").alias("business_date"),
            F.col("demand").alias("demand_mw"),
            F.col("wi").alias("wind_mw"),
            F.col("pv").alias("solar_mw"),
            (F.col("jg") + F.col("jnwrb")).alias("generation_mw"),
            (F.col("swm_p") + F.col("swm_np")).alias("cross_border_mw"),
            F.col("publication_ts_utc").alias("published_at_utc"),
        )
        .withColumn("interval_start_local", F.from_utc_timestamp("interval_start_utc", "Europe/Warsaw"))
        .withColumn("thermal_other_mw", F.col("generation_mw") - F.col("wind_mw") - F.col("solar_mw"))
    )


@dp.materialized_view(
    name="workspace.silver.price",
    comment="Market price of electricity (RCE) in PLN/MWh, one row per 15 minutes",
)
@dp.expect_or_drop("has_interval", "interval_start_utc IS NOT NULL")
@dp.expect_or_drop("price_present", "price_pln_mwh IS NOT NULL")
@dp.expect("price_in_range", "price_pln_mwh BETWEEN -5000 AND 10000")
def price():
    raw = latest_publication(spark.read.table("workspace.bronze.pse_price"), "dtime_utc")
    return raw.select(
        (F.to_timestamp("dtime_utc") - F.expr("INTERVAL 15 MINUTES")).alias("interval_start_utc"),
        F.to_date("business_date").alias("business_date"),
        F.col("rce_pln").alias("price_pln_mwh"),
    )


@dp.materialized_view(
    name="workspace.silver.weather",
    comment="Hourly weather for five places in Poland, newest download kept for every hour",
)
@dp.expect_or_drop("has_hour", "hour_utc IS NOT NULL")
@dp.expect("temperature_in_range", "temperature_c BETWEEN -40 AND 45")
@dp.expect("wind_not_negative", "wind_speed_100m_kmh >= 0")
@dp.expect("radiation_not_negative", "radiation_wm2 >= 0")
def weather():
    raw = spark.read.table("workspace.bronze.weather")
    rows = raw.select(
        "place",
        F.to_timestamp("fetched_at", "yyyyMMdd'T'HHmmss").alias("fetched_at_utc"),
        F.explode(
            F.arrays_zip(
                "hourly.time",
                "hourly.temperature_2m",
                "hourly.wind_speed_100m",
                "hourly.shortwave_radiation",
                "hourly.cloud_cover",
            )
        ).alias("h"),
    ).select(
        "place",
        "fetched_at_utc",
        F.to_timestamp(F.col("h.time")).alias("hour_utc"),
        F.col("h.temperature_2m").cast("double").alias("temperature_c"),
        F.col("h.wind_speed_100m").cast("double").alias("wind_speed_100m_kmh"),
        F.col("h.shortwave_radiation").cast("double").alias("radiation_wm2"),
        F.col("h.cloud_cover").cast("double").alias("cloud_cover_pct"),
    )
    newest_first = Window.partitionBy("place", "hour_utc").orderBy(F.col("fetched_at_utc").desc())
    return (
        rows.withColumn("_rank", F.row_number().over(newest_first))
        .filter("_rank = 1")
        .drop("_rank")
        .withColumn("is_forecast", F.col("hour_utc") > F.col("fetched_at_utc"))
    )
