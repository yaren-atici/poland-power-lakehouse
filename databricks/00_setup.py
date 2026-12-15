# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC Creates the schemas and the landing volume. Safe to run more than once.

# COMMAND ----------

CATALOG = "workspace"

spark.sql(f"USE CATALOG {CATALOG}")

for schema in ["landing", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# raw files from PSE and Open-Meteo are copied here before the pipeline reads them
spark.sql("CREATE VOLUME IF NOT EXISTS landing.raw")

# COMMAND ----------

display(spark.sql("SHOW SCHEMAS"))
