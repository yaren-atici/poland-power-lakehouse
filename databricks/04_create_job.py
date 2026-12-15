# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Create the daily job
# MAGIC Creates the job `poland-power-daily`, or updates it when `job_id` is given. The job runs every morning:
# MAGIC land PSE and weather files, refresh the pipeline, then make the wind forecast.
# MAGIC
# MAGIC `pipeline_id` is on the pipeline page. Leave `job_id` empty the first time, after that put the id of the job here to update it.

# COMMAND ----------

import os

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

JOB_NAME = "poland-power-daily"

dbutils.widgets.text("pipeline_id", "")
dbutils.widgets.text("job_id", "")
pipeline_id = dbutils.widgets.get("pipeline_id").strip()
job_id = dbutils.widgets.get("job_id").strip()

w = WorkspaceClient()
user = w.current_user.me().user_name

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
notebooks = os.path.dirname(notebook_path)

print(notebooks, w.pipelines.get(pipeline_id).name)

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

if job_id:
    w.jobs.reset(job_id=int(job_id), new_settings=settings)
    print(f"updated job {job_id}")
else:
    job_id = w.jobs.create(**settings.as_shallow_dict()).job_id
    print(f"created job {job_id}")

dbutils.notebook.exit(str(job_id))
