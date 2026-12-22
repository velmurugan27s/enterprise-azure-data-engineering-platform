# Databricks notebook source
# MAGIC %md ## 02 - Silver -> Gold (star schema for Synapse / Power BI)
# MAGIC Gold is written as Parquet so Synapse serverless SQL reads it directly.

# COMMAND ----------
import sys
sys.path.append("/Workspace/Repos/<you>/azure-medallion-platform/databricks")
from src import pipeline

dbutils.widgets.text("storage_account", "<storageaccount>")
sa = dbutils.widgets.get("storage_account")
base = lambda c: f"abfss://{c}@{sa}.dfs.core.windows.net"

# COMMAND ----------
gold = pipeline.silver_to_gold(spark, base("silver"), base("gold"), fmt="parquet")
for n, df in gold.items():
    print(n, df.count())
