# Azure Data Engineering Platform: Sales Analytics

**An end-to-end cloud data pipeline that turns raw sales files into business-ready analytics, built on Azure with the Medallion (Bronze / Silver / Gold) architecture.**

**Tech stack:** Azure Data Factory | ADLS Gen2 | Azure Databricks | PySpark | Delta Lake | Azure Synapse (serverless SQL) | Power BI | Bicep | GitHub Actions

---

## Project at a glance

| Item | Details |
|---|---|
| Goal | Give a sales team trustworthy, ready-to-report data from messy raw files |
| Data | AdventureWorks sales: 10 CSV files, 56,046 order lines, 2015 to mid-2017 |
| Result | Clean star-schema data whose totals match an independent calculation: $24.9M revenue, 25,164 orders |
| Quality | 11 automated data-quality checks and 4 unit tests, all passing |

**Status:** The transformation logic, data-quality checks and tests were run end to end on the real data. The Azure configuration files (Data Factory, Databricks notebooks, Synapse SQL, infrastructure code) are written and ready to deploy.

---

## The problem

Raw business data arrives as separate files with inconsistent formats, text-encoded numbers, placeholder values and no guarantee of quality. Analysts cannot report on it directly. This project automates the path from raw files to reliable reporting tables.

## Architecture

![Architecture diagram](docs/architecture.png)

In words: Source files on GitHub, then Azure Data Factory, then Bronze (raw), then Silver (cleaned), then Gold (star schema), then Synapse SQL views, then Power BI.

| Layer | What it holds | What happens here |
|---|---|---|
| Bronze | Raw files, exactly as received | Azure Data Factory copies each file in. Nothing is changed, so the original is always available. |
| Silver | Cleaned, typed tables | Fixes data types, removes duplicates, standardises values, and runs 11 quality checks that stop the pipeline if data is bad. |
| Gold | Business-ready star schema | Sales and returns facts plus date, customer, product and territory dimensions, ready for SQL and Power BI. |

## Key results

- **Reliable numbers:** revenue of $24,914,586.82 and profit of $10,457,715.43 match an independent calculation to the cent.
- **Data quality enforced:** no orphan keys, no duplicate order lines, and bad data is blocked before it reaches reporting.
- **Business insights available:**
  - Revenue grew from $6.4M (2015) to $9.3M (2016); 2017 reached $9.2M in only six months.
  - Bikes generate about 95% of revenue; Accessories have the best margin (about 63%).
  - The United States and Australia are the largest markets.
  - About 2.2% of units sold were returned.

## Data problems solved

| Problem in the raw data | Fix |
|---|---|
| Customer file uses a different text encoding (accented names) | Read with the correct encoding; copy files byte-for-byte in Bronze |
| Income stored as text like "$90,000 " | Strip symbols and convert to a number |
| Placeholder "0" used for product size and style | Replaced with "N/A" |
| Dates stored as text | Converted to proper dates |
| Sales split across three yearly files | Combined into one table with a unique key per order line |
| Rounding drift found during testing (revenue was $3.16 off) | Kept full 4-decimal precision so totals reconcile exactly |

## Skills demonstrated

- **Cloud data engineering:** Azure Data Factory pipelines (metadata-driven, parameterised), ADLS Gen2 data lake design, Azure Databricks
- **Data processing:** PySpark, Delta Lake, data cleansing and validation
- **Data modelling:** dimensional modelling (star schema), fact and dimension design
- **SQL and analytics:** Synapse serverless SQL views, DAX measures for Power BI
- **Engineering practice:** unit testing, automated data-quality checks, CI workflow, infrastructure as code (Bicep), secrets in Key Vault, least-privilege access

## Repository structure

~~~text
config/        list of source files that drives ingestion
adf/           Data Factory pipeline, datasets, linked services, daily trigger
databricks/    PySpark transformations, quality checks, notebooks
synapse/       SQL setup and Gold-layer views
powerbi/       DAX measures
infra/         Bicep template for the Azure resources
tests/         unit tests
docs/          architecture diagram, data dictionary, dashboard specification
data/          the source CSV files
~~~

## Run it yourself

**Locally (no Azure account needed):**

~~~bash
pip install -r requirements.txt
python scripts/run_local.py data out
pytest
~~~

The first command installs the tools. The second runs Bronze, Silver and Gold and prints row counts and totals. The third runs the unit tests.

**On Azure:** deploy `infra/main.bicep`, import the `adf/` folder into Data Factory, connect the Databricks notebooks, then run `synapse/01_setup.sql` and `synapse/02_gold_views.sql`. Replace the placeholders written in angle brackets in the config files with your own resource names.

## Design choices

- **Metadata-driven ingestion:** adding a new source file is one line in `config/sources.json`, not a new pipeline.
- **Testable code:** transformations are plain functions, so the same code runs in notebooks and in unit tests.
- **Fail early:** data-quality checks stop the pipeline before bad data reaches Gold.
- **Cost-conscious:** serverless SQL and small job clusters keep running costs low.

## Known limitations and next steps

- Loads are full refreshes, which suits this fixed dataset. For live data, the next step is incremental loading with Delta MERGE.
- Revenue uses the current product price because the source has no price history.
- Planned: failure alerts, a run-log table, and dashboard screenshots after the first Azure deployment.

---

**Author:** Your Name | LinkedIn: https://www.linkedin.com/in/your-profile | Email: your.email@example.com
