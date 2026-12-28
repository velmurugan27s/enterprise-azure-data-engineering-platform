-- Run on the Synapse SERVERLESS (built-in) endpoint, connected to the 'master' db first.
CREATE DATABASE gold_db;
GO
USE gold_db;
GO
CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<strong-password-from-key-vault>';
GO
-- Workspace managed identity needs Storage Blob Data Reader on the lake.
CREATE DATABASE SCOPED CREDENTIAL lake_cred WITH IDENTITY = 'Managed Identity';
GO
CREATE EXTERNAL DATA SOURCE gold_src
WITH (LOCATION = 'https://<storageaccount>.dfs.core.windows.net/gold', CREDENTIAL = lake_cred);
GO
CREATE SCHEMA gold;
GO
