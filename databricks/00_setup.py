# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC Schemas and the landing volume.

# COMMAND ----------

CATALOG = "workspace"

spark.sql(f"USE CATALOG {CATALOG}")

for schema in ["landing", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

spark.sql("CREATE VOLUME IF NOT EXISTS landing.raw")

# COMMAND ----------

display(spark.sql("SHOW SCHEMAS"))
