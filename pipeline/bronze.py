from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = "/Volumes/workspace/landing/raw"

GENERATION_HINTS = (
    "jg double, jga double, jgm double, jgo double, jgm1 double, jgm2 double, "
    "jgw1 double, jgw2 double, jgz1 double, jgz2 double, jgz3 double, "
    "pv double, wi double, demand double, jnwrb double, swm_p double, swm_np double"
)


def read_landing(folder, hints=None):
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
    )
    if hints:
        reader = reader.option("cloudFiles.schemaHints", hints)
    return (
        reader.load(f"{LANDING}/{folder}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="workspace.bronze.pse_generation",
    comment="Raw rows of the PSE report his-wlk-cal, one row per 15 minutes",
)
def pse_generation():
    return read_landing("pse/his-wlk-cal", GENERATION_HINTS)


@dp.table(
    name="workspace.bronze.pse_price",
    comment="Raw rows of the PSE report rce-pln, one row per 15 minutes",
)
def pse_price():
    return read_landing("pse/rce-pln", "rce_pln double")


@dp.table(
    name="workspace.bronze.weather",
    comment="Raw Open-Meteo responses, one row per place and download",
)
def weather():
    return read_landing("weather")
