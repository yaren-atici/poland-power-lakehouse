# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Wind forecast
# MAGIC Predicts hourly wind generation in Poland from the wind speed forecast in the north.
# MAGIC The model is trained on the history, checked on the last 30 days, and then used for the next two days.

# COMMAND ----------

import mlflow
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.metrics import mean_absolute_error

FEATURES = ["north_wind_speed_kmh", "avg_temperature_c", "hour", "month"]
TEST_DAYS = 30

# COMMAND ----------

def add_time_columns(df):
    df = df.copy()
    df["hour"] = df["hour_utc"].dt.hour
    df["month"] = df["hour_utc"].dt.month
    return df


history = (
    spark.read.table("workspace.gold.hourly_weather_energy")
    .select("hour_utc", "wind_mw", "north_wind_speed_kmh", "avg_temperature_c")
    .dropna()
    .orderBy("hour_utc")
    .toPandas()
)
history = add_time_columns(history)

split = history["hour_utc"].max() - pd.Timedelta(days=TEST_DAYS)
train = history[history["hour_utc"] <= split]
test = history[history["hour_utc"] > split]
print(f"train hours: {len(train)}, test hours: {len(test)}")

# COMMAND ----------

user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_tracking_uri("databricks")
mlflow.set_registry_uri("databricks-uc")
mlflow.autolog(disable=True)
mlflow.set_experiment(f"/Users/{user}/poland-power-wind-forecast")

with mlflow.start_run(run_name="gradient_boosting"):
    params = {"n_estimators": 300, "max_depth": 3, "learning_rate": 0.05}
    model = GradientBoostingRegressor(random_state=42, **params)
    model.fit(train[FEATURES], train["wind_mw"])

    mae = mean_absolute_error(test["wind_mw"], model.predict(test[FEATURES]))
    baseline_mae = mean_absolute_error(test["wind_mw"], [train["wind_mw"].mean()] * len(test))

    mlflow.log_params(params)
    mlflow.log_param("features", ",".join(FEATURES))
    mlflow.log_metric("mae_mw", mae)
    mlflow.log_metric("baseline_mae_mw", baseline_mae)

print(f"MAE on the last {TEST_DAYS} days: {mae:.0f} MW (always guessing the average: {baseline_mae:.0f} MW)")

# COMMAND ----------

model.fit(history[FEATURES], history["wind_mw"])

forecast_weather = spark.sql("""
    SELECT
        hour_utc,
        avg(CASE WHEN place IN ('gdansk', 'szczecin') THEN wind_speed_100m_kmh END) AS north_wind_speed_kmh,
        avg(temperature_c) AS avg_temperature_c
    FROM workspace.silver.weather
    WHERE is_forecast
    GROUP BY hour_utc
""").toPandas()
forecast_weather = add_time_columns(forecast_weather.dropna())

forecast_weather["predicted_wind_mw"] = model.predict(forecast_weather[FEATURES]).clip(min=0)
forecast_weather["created_at"] = pd.Timestamp.now(tz="UTC").tz_localize(None)
forecast_weather["test_mae_mw"] = mae

(
    spark.createDataFrame(forecast_weather.drop(columns=["hour", "month"]))
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.gold.wind_forecast")
)
display(spark.read.table("workspace.gold.wind_forecast").orderBy("hour_utc"))
