# Azure Data Engineering Platform – Sales Analytics

An end-to-end Azure data engineering project that transforms raw AdventureWorks sales data into clean, reliable and analytics-ready datasets using the **Medallion Architecture (Bronze, Silver and Gold)**.

Built using Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Delta Lake, Azure Synapse Analytics and Power BI.

## Project Overview

The goal of this project is to build a scalable data pipeline that ingests raw sales data, performs data cleaning and validation, and prepares business-ready datasets for analytics and reporting.

| Category | Details |
|---|---|
| Source | AdventureWorks Sales Dataset |
| Data | 10 CSV files covering 2015–2017 |
| Records | 56,046 order lines |
| Architecture | Medallion Architecture |
| Processing | PySpark and Delta Lake |
| Data Warehouse | Azure Synapse Analytics |
| Reporting | Power BI |

## Architecture

```text
       AdventureWorks CSV Files
                  |
                  v
         Azure Data Factory
             (Ingestion)
                  |
                  v
       Azure Data Lake Storage
               (Bronze)
                  |
                  v
          Azure Databricks
               (PySpark)
                  |
                  v
           Delta Lake
            (Silver)
                  |
                  v
        Data Transformation
                  |
                  v
             Gold Layer
           (Star Schema)
                  |
                  v
       Azure Synapse Analytics
                  |
                  v
              Power BI
           (Visualization)
```

## Medallion Architecture

| Layer | Description |
|---|---|
| Bronze | Stores raw source files without modifying the original data. |
| Silver | Cleans data, handles missing values, standardizes formats and performs data-quality checks. |
| Gold | Organizes transformed data into fact and dimension tables for business analytics. |

## Key Features

- **Data Ingestion:** Ingests AdventureWorks CSV datasets using Azure Data Factory.
- **Metadata-Driven Pipeline:** Uses configuration-driven source definitions to manage ingestion.
- **Data Lake:** Organizes data using Bronze, Silver and Gold layers in ADLS Gen2.
- **Data Transformation:** Uses PySpark and Databricks notebooks for data cleaning and transformation.
- **Data Quality:** Implements automated checks to validate data before loading analytical datasets.
- **Data Modelling:** Designs a star schema with sales and returns fact tables and supporting dimensions.
- **Data Warehousing:** Creates analytical SQL views using Azure Synapse Analytics.
- **Business Analytics:** Includes Power BI DAX measures for sales reporting.
- **Infrastructure as Code:** Includes Azure Bicep infrastructure configuration.
- **Testing:** Includes Python unit tests and a GitHub Actions workflow.

## Business Insights

The processed sales data provides the following insights:

- Total revenue: **$24.91 million**
- Total profit: **$10.45 million**
- Total orders: **25,164**
- Bikes contribute approximately **95% of revenue**.
- Accessories have the highest profit margin.
- The United States and Australia are the largest markets.
- Approximately **2.2% of units sold were returned**.

## Data Quality and Validation

The project addresses common data issues found in raw business datasets:

- Handles different CSV encodings.
- Converts text-based numbers into numeric data types.
- Standardizes missing and placeholder values.
- Converts text-based dates into proper date formats.
- Removes duplicate records.
- Validates relationships between fact and dimension tables.
- Maintains numeric precision to ensure accurate business totals.

**Validation results:** 11 automated data-quality checks and 4 unit tests passed in local execution.

## Technology Stack

| Category | Technologies |
|---|---|
| Cloud | Microsoft Azure |
| Orchestration | Azure Data Factory |
| Storage | Azure Data Lake Storage Gen2 |
| Processing | Azure Databricks, Apache Spark, PySpark |
| Data Format | Delta Lake |
| Data Warehouse | Azure Synapse Analytics |
| Visualization | Power BI, DAX |
| Programming | Python, SQL |
| Infrastructure | Azure Bicep |
| Testing | Pytest |
| CI/CD | GitHub Actions |
| Version Control | Git, GitHub |

## Repository Structure

```text
azure-data-engineering-platform/
│
├── adf/
│   ├── dataset/
│   ├── linkedService/
│   ├── pipeline/
│   └── trigger/
│
├── config/
│   └── sources.json
│
├── databricks/
│   ├── notebooks/
│   └── src/
│       ├── transformations.py
│       ├── quality_checks.py
│       └── pipeline.py
│
├── data/
│   └── AdventureWorks CSV files
│
├── docs/
│   ├── data_dictionary.md
│   └── powerbi_dashboard_spec.md
│
├── infra/
│   └── main.bicep
│
├── powerbi/
│   └── measures.dax
│
├── scripts/
│   └── run_local.py
│
├── synapse/
│   ├── 01_setup.sql
│   └── 02_gold_views.sql
│
├── tests/
│   └── test_transformations.py
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── requirements.txt
├── .gitignore
└── README.md
```

## Run Locally

The transformation logic and tests can be executed locally without an Azure account.

**1. Clone the repository**

```bash
git clone https://github.com/velmurugan27s/enterprise-azure-data-engineering-platform.git

cd enterprise-azure-data-engineering-platform
```

**2. Install dependencies**

```bash
pip install -r requirements.txt
```

**3. Run the data pipeline**

```bash
python scripts/run_local.py data out
```

**4. Run unit tests**

```bash
pytest
```

## Design Decisions

- **Metadata-driven ingestion:** Source definitions are maintained in a configuration file.
- **Medallion Architecture:** Separates raw, cleaned and business-ready datasets.
- **Reusable transformations:** Keeps transformation logic separate from notebook orchestration.
- **Data quality validation:** Identifies invalid data before it reaches analytical tables.
- **Full refresh strategy:** Uses full data refreshes for the current fixed dataset.

## Future Improvements

- Implement incremental data loading using Delta Lake MERGE.
- Add pipeline failure notifications and monitoring.
- Implement automated pipeline execution in Azure.
- Add Power BI dashboard screenshots and reporting examples.

## Author

**Velmurugan S**

Aspiring Data Engineer | Python | SQL | PySpark | Azure

GitHub: https://github.com/velmurugan27s

LinkedIn: https://www.linkedin.com/in/velmurugan-s-5702b8429/
