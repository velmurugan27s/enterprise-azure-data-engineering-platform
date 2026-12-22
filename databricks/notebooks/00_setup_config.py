# Databricks notebook source
# MAGIC %md ## 00 - Setup: storage access via Key Vault-backed secret scope
# MAGIC Create a secret scope `kv-scope` (Key Vault backed) holding `sp-client-id`, `sp-client-secret`, `sp-tenant-id`.
# MAGIC With Unity Catalog + access connector you can skip this and use external locations instead.

# COMMAND ----------
dbutils.widgets.text("storage_account", "<storageaccount>")
storage_account = dbutils.widgets.get("storage_account")

scope = "kv-scope"
spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net", dbutils.secrets.get(scope, "sp-client-id"))
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net", dbutils.secrets.get(scope, "sp-client-secret"))
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
               f"https://login.microsoftonline.com/{dbutils.secrets.get(scope, 'sp-tenant-id')}/oauth2/token")

# COMMAND ----------
display(dbutils.fs.ls(f"abfss://bronze@{storage_account}.dfs.core.windows.net/"))
