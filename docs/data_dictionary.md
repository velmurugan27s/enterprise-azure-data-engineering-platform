# Data dictionary (Gold)

| Table | Grain | Rows | Key columns |
|---|---|---|---|
| fact_sales | one order line | 56,046 | order_number + order_line_item; FKs date_key, product_key, customer_key, territory_key; measures order_quantity, revenue, cost, profit |
| fact_returns | one return record | 1,809 | date_key, product_key, territory_key; return_quantity, return_value |
| dim_customer | customer | 18,148 | customer_key; demographics, income_band, age_group |
| dim_product | product | 293 | product_key; category/subcategory flattened in, unit_cost, unit_price |
| dim_territory | sales territory | 10 | territory_key; region, country, continent |
| dim_date | day | 912 | date_key (yyyyMMdd), 2015-01-01 to 2017-06-30 |

**Derived rules:** revenue = order_quantity x unit_price; cost = order_quantity x unit_cost; profit = revenue - cost
(kept at 4-decimal precision so totals reconcile exactly). The source has no price-at-sale, so current product price is used.

# Data-quality findings and handling (Bronze -> Silver)

| Finding | Handling |
|---|---|
| Customers CSV is Latin-1 encoded (accented names) | read with ISO-8859-1; Binary copy in ADF preserves bytes |
| AnnualIncome stored as text like "$90,000 " | strip $ , whitespace, cast int |
| 130 customers with null Prefix/Gender | defaulted to UNKNOWN / U |
| Product Size/Style use "0" as placeholder; 50 null colors | mapped to "N/A" |
| Dates are M/d/yyyy strings | parsed to DATE |
| Sales split across 3 yearly files | unioned via folder read; PK = order_number + line item |
| Referential integrity | gate fails the run on any orphan product/customer/territory key (0 found) |
