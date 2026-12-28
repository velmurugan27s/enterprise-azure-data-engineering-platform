USE gold_db;
GO
-- One view per gold table. Re-run safely with CREATE OR ALTER.
CREATE OR ALTER VIEW gold.dim_date AS
SELECT * FROM OPENROWSET(BULK 'dim_date/', DATA_SOURCE='gold_src', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW gold.dim_customer AS
SELECT * FROM OPENROWSET(BULK 'dim_customer/', DATA_SOURCE='gold_src', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW gold.dim_product AS
SELECT * FROM OPENROWSET(BULK 'dim_product/', DATA_SOURCE='gold_src', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW gold.dim_territory AS
SELECT * FROM OPENROWSET(BULK 'dim_territory/', DATA_SOURCE='gold_src', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW gold.fact_sales AS
SELECT * FROM OPENROWSET(BULK 'fact_sales/', DATA_SOURCE='gold_src', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW gold.fact_returns AS
SELECT * FROM OPENROWSET(BULK 'fact_returns/', DATA_SOURCE='gold_src', FORMAT='PARQUET') AS r;
GO
-- Reporting views (denormalised, handy for Power BI DirectQuery or ad-hoc SQL)
CREATE OR ALTER VIEW gold.vw_sales_by_month AS
SELECT d.[year], d.[month], d.month_name,
       SUM(f.revenue) AS revenue, SUM(f.profit) AS profit, SUM(f.order_quantity) AS units,
       COUNT(DISTINCT f.order_number) AS orders
FROM gold.fact_sales f JOIN gold.dim_date d ON d.date_key = f.date_key
GROUP BY d.[year], d.[month], d.month_name;
GO
CREATE OR ALTER VIEW gold.vw_product_performance AS
SELECT p.category_name, p.subcategory_name, p.product_name,
       SUM(f.revenue) AS revenue, SUM(f.profit) AS profit, SUM(f.order_quantity) AS units,
       ISNULL(SUM(r.return_quantity),0) AS units_returned
FROM gold.dim_product p
LEFT JOIN gold.fact_sales f ON f.product_key = p.product_key
LEFT JOIN (SELECT product_key, SUM(return_quantity) AS return_quantity FROM gold.fact_returns GROUP BY product_key) r
       ON r.product_key = p.product_key
GROUP BY p.category_name, p.subcategory_name, p.product_name;
GO
-- Sanity check: expect 56,046 rows and revenue = 24,914,586.82
SELECT COUNT(*) AS fact_rows, SUM(revenue) AS total_revenue FROM gold.fact_sales;
