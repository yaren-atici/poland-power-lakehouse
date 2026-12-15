# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Land PSE files
# MAGIC The PSE API is not reachable from Databricks Free Edition, so a GitHub Actions
# MAGIC workflow saves the daily files in the repo. This notebook copies new files
# MAGIC from GitHub into the landing volume.

# COMMAND ----------

import os
import requests

dbutils.widgets.text("github_repo", "yaren-atici/poland-power-lakehouse")
GITHUB_REPO = dbutils.widgets.get("github_repo")

LANDING = "/Volumes/workspace/landing/raw/pse"
REPORTS = ["his-wlk-cal", "rce-pln"]

# COMMAND ----------

def list_github_files(folder):
    """Returns (name, download_url) for every JSON file in a folder of the repo."""
    url = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{folder}"
    response = requests.get(url, timeout=30)
    if response.status_code == 404:
        return []
    response.raise_for_status()
    files = []
    for item in response.json():
        if item["type"] == "file" and item["name"].endswith(".json"):
            files.append((item["name"], item["download_url"]))
        elif item["type"] == "dir":
            # data is split by year: data/pse/<report>/<year>/<date>.json
            files.extend(list_github_files(item["path"]))
    return files

# COMMAND ----------

copied = 0
for report in REPORTS:
    target_dir = f"{LANDING}/{report}"
    os.makedirs(target_dir, exist_ok=True)
    already_landed = set(os.listdir(target_dir))

    for name, download_url in list_github_files(f"data/pse/{report}"):
        if name in already_landed:
            continue
        content = requests.get(download_url, timeout=30).text
        with open(f"{target_dir}/{name}", "w", encoding="utf-8") as f:
            f.write(content)
        copied += 1
        print(f"landed {report}/{name}")

print(f"new files: {copied}")
