# Enterprise End-to-End Azure Data Engineering Platform

Medallion-architecture pipeline on **AdventureWorks sales data** (10 CSVs, 56K order lines):
**GitHub (HTTP) -> ADF -> ADLS Gen2 -> Databricks (PySpark/Delta) -> Synapse serverless SQL -> Power BI**

```mermaid
flowchart LR
  A[GitHub raw CSVs] -->|ADF Lookup + ForEach + Copy| B[(Bronze<br/>raw CSV)]
  B -->|Databricks: cleanse, type, dedupe, DQ gates| C[(Silver<br/>Delta)]
  C -->|Databricks: star schema| D[(Gold<br/>Parquet)]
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
