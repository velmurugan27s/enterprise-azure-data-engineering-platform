# Databricks notebook source
# MAGIC %md ## 01 - Bronze -> Silver (cleanse, type, dedupe, quality gates, Delta)
# MAGIC Upload `databricks/src/` to the workspace (Repos) so `src.pipeline` is importable.

# COMMAND ----------
import sys
sys.path.append("/Workspace/Repos/<you>/azure-medallion-platform/databricks")
from src import pipeline

dbutils.widgets.text("storage_account", "<storageaccount>")
sa = dbutils.widgets.get("storage_account")
base = lambda c: f"abfss://{c}@{sa}.dfs.core.windows.net"

# COMMAND ----------
# Raises (and fails the ADF activity) if any data-quality check fails.
tables = pipeline.bronze_to_silver(spark, base("bronze"), base("silver"), fmt="delta")
for n, df in tables.items():
    print(n, df.count())
