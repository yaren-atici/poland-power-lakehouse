# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Create the daily job
# MAGIC Creates the job `poland-power-daily`, or updates it if it already exists:
# MAGIC land PSE and weather files, refresh the pipeline, then make the wind forecast.

# COMMAND ----------

import os

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

JOB_NAME = "poland-power-daily"
PIPELINE_NAME = "poland-power-pipeline"

w = WorkspaceClient()
user = w.current_user.me().user_name

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
notebooks = os.path.dirname(notebook_path)

pipelines = list(w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NAME}'"))
pipeline_id = pipelines[0].pipeline_id
print(notebooks, pipeline_id)

# COMMAND ----------

def notebook_task(key, name, after=None):
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(notebook_path=f"{notebooks}/{name}", source=jobs.Source.WORKSPACE),
        depends_on=[jobs.TaskDependency(task_key=k) for k in (after or [])],
    )


settings = jobs.JobSettings(
    name=JOB_NAME,
    tasks=[
        notebook_task("land_pse", "01_land_pse"),
        notebook_task("land_weather", "02_land_weather"),
        jobs.Task(
            task_key="refresh_pipeline",
            pipeline_task=jobs.PipelineTask(pipeline_id=pipeline_id),
            depends_on=[jobs.TaskDependency(task_key="land_pse"), jobs.TaskDependency(task_key="land_weather")],
        ),
        notebook_task("wind_forecast", "03_wind_forecast", after=["refresh_pipeline"]),
    ],
    schedule=jobs.CronSchedule(quartz_cron_expression="0 41 7 * * ?", timezone_id="Europe/Warsaw"),
    email_notifications=jobs.JobEmailNotifications(on_failure=[user]),
    max_concurrent_runs=1,
)

existing = list(w.jobs.list(name=JOB_NAME))
if existing:
    job_id = existing[0].job_id
    w.jobs.reset(job_id=job_id, new_settings=settings)
    print(f"updated job {job_id}")
else:
    job_id = w.jobs.create(**settings.as_shallow_dict()).job_id
    print(f"created job {job_id}")
