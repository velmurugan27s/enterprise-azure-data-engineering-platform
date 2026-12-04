# Enterprise End-to-End Azure Data Engineering Platform

Medallion-architecture pipeline on **AdventureWorks sales data** (10 CSVs, 56K order lines):
**GitHub (HTTP) -> ADF -> ADLS Gen2 -> Databricks (PySpark/Delta) -> Synapse serverless SQL -> Power BI**

```mermaid
flowchart LR
  A[GitHub raw CSVs] -->|ADF Lookup + ForEach + Copy| B[(Bronze<br/>raw CSV)]
  B -->|Databricks: cleanse, type, dedupe, DQ gates| C[(Silver<br/>Delta)]
  C -->|Databricks: star schema| D[(Gold<br/>Parquet)]# Azure Data Engineering Platform: Sales Analytics

**An end-to-end cloud data pipeline that turns raw sales files into business-ready analytics, built on Azure with the Medallion (Bronze / Silver / Gold) architecture.**

![Azure](https://img.shields.io/badge/Azure-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4)
![SQL](https://img.shields.io/badge/SQL-336791)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?logo=powerbi&logoColor=black)

---

## Project at a glance

| | |
|---|---|
| **Goal** | Give a sales team trustworthy, ready-to-report data from messy raw files |
| **Data** | AdventureWorks sales: 10 CSV files, 56,046 order lines, 2015 to mid-2017 |
| **Stack** | Azure Data Factory, ADLS Gen2, Azure Databricks (PySpark, Delta Lake), Azure Synapse (serverless SQL), Power BI |
| **Result** | Clean star-schema data whose totals match an independent calculation: **$24.9M revenue, 25,164 orders** |
| **Quality** | 11 automated data-quality checks and 4 unit tests, all passing |

**Status:** The transformation logic, data-quality checks and tests were run end to end on the real data. The Azure configuration files (ADF, Databricks notebooks, Synapse SQL, infrastructure code) are written and ready to deploy.

---

## The problem

Raw business data arrives as separate files with inconsistent formats, text-encoded numbers, placeholder values and no guarantee of quality. Analysts cannot report on it directly. This project automates the path from raw files to reliable reporting tables.

## How it works

```mermaid
flowchart LR
  A[Source files<br/>on GitHub] -->|Azure Data Factory| B[(Bronze<br/>raw copy)]
  B -->|Databricks + PySpark<br/>clean, validate| C[(Silver<br/>cleaned Delta tables)]
  C -->|Databricks + PySpark<br/>model| D[(Gold<br/>star schema)]
  D -->|Synapse SQL views| E[Power BI<br/>dashboards]
```

| Layer | What it holds | What happens here |
|---|---|---|
| **Bronze** | Raw files, exactly as received | Azure Data Factory copies each file in. Nothing is changed, so the original is always available. |
| **Silver** | Cleaned, typed tables | Fixes data types, removes duplicates, standardises values, and runs 11 quality checks that stop the pipeline if data is bad. |
| **Gold** | Business-ready star schema | Sales and returns facts plus date, customer, product and territory dimensions, ready for SQL and Power BI. |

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
| Income stored as text like `"$90,000 "` | Strip symbols and convert to a number |
| Placeholder `"0"` used for product size and style | Replaced with `N/A` |
| Dates stored as text | Converted to proper dates |
| Sales split across three yearly files | Combined into one table with a unique key per order line |
| Rounding drift found during testing (revenue was $3.16 off) | Kept full 4-decimal precision so totals reconcile exactly |

## Skills demonstrated

- **Cloud data engineering:** Azure Data Factory pipelines (metadata-driven, parameterised), ADLS Gen2 data lake design, Azure Databricks
- **Data processing:** PySpark, Delta Lake, data cleansing and validation
- **Data modelling:** dimensional modelling (star schema), fact and dimension design
- **SQL and analytics:** Synapse serverless SQL views, DAX measures for Power BI
- **Engineering practice:** unit testing, automated data-quality gates, CI workflow, infrastructure as code (Bicep), secrets in Key Vault, least-privilege access

## Repository structure

```
config/        list of source files that drives ingestion
adf/           Data Factory pipeline, datasets, linked services, daily trigger
databricks/    PySpark transformations, quality checks, notebooks
synapse/       SQL setup and Gold-layer views
powerbi/       DAX measures
infra/         Bicep template for the Azure resources
tests/         unit tests
docs/          data dictionary and dashboard specification
data/          the source CSV files
```

## Run it yourself

**Locally (no Azure account needed):**
```bash
pip install -r requirements.txt
python scripts/run_local.py data out     # runs Bronze -> Silver -> Gold and prints row counts and totals
pytest                                   # runs the unit tests
```

**On Azure:** deploy `infra/main.bicep`, import the `adf/` folder into Data Factory, connect the Databricks notebooks, then run `synapse/01_setup.sql` and `synapse/02_gold_views.sql`. Replace the `<placeholders>` in the config files with your own resource names.

## Design choices

- **Metadata-driven ingestion:** adding a new source file is one line in `config/sources.json`, not a new pipeline.
- **Testable code:** transformations are plain functions, so the same code runs in notebooks and in unit tests.
- **Fail early:** data-quality checks stop the pipeline before bad data reaches Gold.
- **Cost-conscious:** serverless SQL and small job clusters keep running costs low.

## Known limitations and next steps

- Loads are full refreshes, which suits this fixed dataset. For live data, the next step is incremental loading with Delta `MERGE`.
- Revenue uses the current product price because the source has no price history.
- Planned: failure alerts and a run-log table, and dashboard screenshots after the first Azure deployment.

<!-- Add Power BI and ADF screenshots here after deployment. -->

---

**Author:** [Your Name] | [LinkedIn](https://www.linkedin.com/in/your-profile) | [your.email@example.com](mailto:your.email@example.com)
  D -->|external views| E[Synapse serverless SQL]
  E --> F[Power BI]
  KV[Key Vault + Managed Identity + RBAC] -.-> B & C & D
```

## Data
Customers, Products (+ categories, subcategories), Territories, Calendar, Returns, Sales 2015-2017
(source: public AdventureWorks sales dataset). Coverage: 2015-01-01 to 2017-06-30.

## Layers
| Layer | Format | What happens |
|---|---|---|
| Bronze | raw CSV, byte-for-byte copy | ADF copies files as **Binary** (preserves Latin-1 encoding), driven by `config/sources.json` |
| Silver | Delta | typed, trimmed, deduped, standardised, **11 automated data-quality checks** that fail the pipeline |
| Gold | Parquet star schema | `fact_sales`, `fact_returns`, `dim_date/customer/product/territory` |

## Repository layout
```
config/sources.json        metadata that drives ingestion (add a file = add a line)
adf/                       linked services, datasets, pl_master pipeline, daily trigger
databricks/src/            transformations.py (pure functions), quality_checks.py, pipeline.py
databricks/notebooks/      00 setup, 01 bronze->silver, 02 silver->gold
synapse/                   setup + gold views + reporting views
powerbi/measures.dax       DAX measures;  docs/ has data dictionary + dashboard spec
infra/main.bicep           storage, ADF, Databricks, Synapse, Key Vault, RBAC
tests/ + scripts/run_local.py + .github/workflows/ci.yml
data/                      the source CSVs (push these to your GitHub repo; ADF reads them via raw URL)
```

## Validated results
The transformation code was executed end-to-end locally (PySpark 4.3, local mode) on the provided files:

| Check | Result |
|---|---|
| Row counts | fact_sales 56,046 - fact_returns 1,809 - dim_customer 18,148 - dim_product 293 - dim_territory 10 - dim_date 912 |
| Data-quality gates | 11/11 passed (no orphan keys, no duplicate lines) |
| Revenue / cost / profit | $24,914,586.82 / $14,456,871.39 / $10,457,715.43 (reconciles with an independent pandas calculation) |
| Unit tests | 4 passed |

Not yet run: the Azure-side pieces (ADF, Databricks cluster, Synapse, Power BI). They are written to spec but need your subscription to deploy.

## Insights the dashboard surfaces
- Revenue $6.4M (2015) -> $9.3M (2016); 2017 reaches $9.2M in only six months.
- Bikes drive 95% of revenue ($23.6M, ~41% margin); Accessories have the best margin (~63%) but only $0.9M revenue; Clothing is small.
- United States ($7.9M) and Australia ($7.4M) lead; UK $2.9M, Germany $2.5M.
- 25,164 orders from 17,416 customers; overall margin 42%; 1,828 units returned of 84,174 sold (2.2%).
- The Components category has no sales in this dataset.

## How to run
**Locally (no Azure):** `pip install -r requirements.txt && python scripts/run_local.py data out && pytest`

**On Azure:**
1. `az group create ...` then deploy `infra/main.bicep`. Set the Synapse admin password via Key Vault or a secure param first.
2. Push this repo to GitHub (public, or add auth to `ls_http_github`). Upload `config/sources.json` to the `config` container.
3. Create a Databricks secret scope backed by Key Vault; connect the Repo; give the Databricks service principal Storage Blob Data Contributor.
4. Import `adf/` into your Data Factory (Git integration), replace `<placeholders>`, run `pl_master` with your `github_path`.
5. Run `synapse/01_setup.sql`, `02_gold_views.sql`; the last query should return 56,046 rows / 24,914,586.82.
6. Power BI Desktop -> Azure Synapse SQL -> `<workspace>-ondemand.sql.azuresynapse.net`, db `gold_db`; add `powerbi/measures.dax`.

## Design decisions
- **Metadata-driven ingestion** instead of ten hard-coded copies.
- **Transformations as pure functions**, so they are unit-tested and reused unchanged by notebooks.
- **Gold as Parquet** for painless serverless SQL access; Silver as Delta for ACID and reprocessing.
- **Quality gates fail the run** before bad data reaches Gold.
- Managed identity + Key Vault, no keys in code. Serverless SQL and 1-worker job clusters keep cost near zero.

## Known limitations / next steps
- Revenue uses current product price (no price history in source). Full-refresh loads suit this static dataset; an incremental MERGE pattern would suit a live feed.
- Add Azure Monitor alerts, a run-log table, and a Power BI screenshot once deployed.
