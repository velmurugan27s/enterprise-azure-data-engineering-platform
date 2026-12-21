"""Pure PySpark transformations for the AdventureWorks medallion pipeline.

Every function takes DataFrames and returns a DataFrame, with no I/O, so the same
code runs in Databricks notebooks and in local pytest.
Date format in the source files is M/d/yyyy.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

DATE_FMT = "M/d/yyyy"


def _to_date(col):
    return F.to_date(F.trim(F.col(col)), DATE_FMT)


# ------------------------------ SILVER ------------------------------
def clean_calendar(df: DataFrame) -> DataFrame:
    return (df.withColumn("date", _to_date("Date")).select("date")
              .filter(F.col("date").isNotNull()).dropDuplicates())


def clean_customers(df: DataFrame) -> DataFrame:
    return (
        df.select(
            F.col("CustomerKey").cast("int").alias("customer_key"),
            F.upper(F.trim("Prefix")).alias("prefix"),
            F.initcap(F.trim("FirstName")).alias("first_name"),
            F.initcap(F.trim("LastName")).alias("last_name"),
            _to_date("BirthDate").alias("birth_date"),
            F.upper(F.trim("MaritalStatus")).alias("marital_status"),
            F.upper(F.trim("Gender")).alias("gender"),
            F.lower(F.trim("EmailAddress")).alias("email"),
            F.regexp_replace(F.trim("AnnualIncome"), r"[$,\s]", "").cast("int").alias("annual_income"),
            F.col("TotalChildren").cast("int").alias("total_children"),
            F.trim("EducationLevel").alias("education_level"),
            F.trim("Occupation").alias("occupation"),
            F.upper(F.trim("HomeOwner")).alias("home_owner"),
        )
        .filter(F.col("customer_key").isNotNull())
        .dropDuplicates(["customer_key"])
        .withColumn("prefix", F.coalesce("prefix", F.lit("UNKNOWN")))
        .withColumn("gender", F.coalesce("gender", F.lit("U")))
    )


def clean_product_categories(df: DataFrame) -> DataFrame:
    return df.select(F.col("ProductCategoryKey").cast("int").alias("product_category_key"),
                     F.trim("CategoryName").alias("category_name")).dropDuplicates(["product_category_key"])


def clean_product_subcategories(df: DataFrame) -> DataFrame:
    return df.select(F.col("ProductSubcategoryKey").cast("int").alias("product_subcategory_key"),
                     F.trim("SubcategoryName").alias("subcategory_name"),
                     F.col("ProductCategoryKey").cast("int").alias("product_category_key")
                     ).dropDuplicates(["product_subcategory_key"])


def _zero_to_na(col):
    # Source uses "0" as a placeholder for "not applicable" in size/style.
    return F.when(F.trim(F.col(col)).isin("0", ""), F.lit("N/A")).otherwise(F.trim(F.col(col)))


def clean_products(df: DataFrame) -> DataFrame:
    return (
        df.select(
            F.col("ProductKey").cast("int").alias("product_key"),
            F.col("ProductSubcategoryKey").cast("int").alias("product_subcategory_key"),
            F.trim("ProductSKU").alias("sku"),
            F.trim("ProductName").alias("product_name"),
            F.trim("ModelName").alias("model_name"),
            F.trim("ProductDescription").alias("description"),
            F.coalesce(F.trim("ProductColor"), F.lit("N/A")).alias("color"),
            _zero_to_na("ProductSize").alias("size"),
            _zero_to_na("ProductStyle").alias("style"),
            F.col("ProductCost").cast("decimal(18,4)").alias("unit_cost"),
            F.col("ProductPrice").cast("decimal(18,4)").alias("unit_price"),
        )
        .filter(F.col("product_key").isNotNull())
        .dropDuplicates(["product_key"])
    )


def clean_territories(df: DataFrame) -> DataFrame:
    return df.select(F.col("SalesTerritoryKey").cast("int").alias("territory_key"),
                     F.trim("Region").alias("region"), F.trim("Country").alias("country"),
                     F.trim("Continent").alias("continent")).dropDuplicates(["territory_key"])


def clean_sales(df: DataFrame) -> DataFrame:
    return (
        df.select(
            _to_date("OrderDate").alias("order_date"),
            _to_date("StockDate").alias("stock_date"),
            F.trim("OrderNumber").alias("order_number"),
            F.col("OrderLineItem").cast("int").alias("order_line_item"),
            F.col("ProductKey").cast("int").alias("product_key"),
            F.col("CustomerKey").cast("int").alias("customer_key"),
            F.col("TerritoryKey").cast("int").alias("territory_key"),
            F.col("OrderQuantity").cast("int").alias("order_quantity"),
        )
        .filter(F.col("order_number").isNotNull() & F.col("order_date").isNotNull()
                & (F.col("order_quantity") > 0))
        .dropDuplicates(["order_number", "order_line_item"])
    )


def clean_returns(df: DataFrame) -> DataFrame:
    return (
        df.select(_to_date("ReturnDate").alias("return_date"),
                  F.col("TerritoryKey").cast("int").alias("territory_key"),
                  F.col("ProductKey").cast("int").alias("product_key"),
                  F.col("ReturnQuantity").cast("int").alias("return_quantity"))
          .filter(F.col("return_date").isNotNull() & (F.col("return_quantity") > 0))
          .dropDuplicates()
    )


# ------------------------------ GOLD ------------------------------
def build_dim_date(calendar: DataFrame) -> DataFrame:
    d = F.col("date")
    return calendar.select(
        F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
        d.alias("date"),
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.month(d).alias("month"),
        F.date_format(d, "MMMM").alias("month_name"),
        F.weekofyear(d).alias("week_of_year"),
        F.dayofweek(d).alias("day_of_week"),
        F.date_format(d, "EEEE").alias("day_name"),
        (F.dayofweek(d).isin(1, 7)).alias("is_weekend"),
    )


def build_dim_customer(customers: DataFrame) -> DataFrame:
    return (customers
            .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
            .withColumn("age", F.floor(F.months_between(F.lit("2017-06-30").cast("date"), "birth_date") / 12).cast("int"))
            .withColumn("income_band", F.when(F.col("annual_income") < 40000, "Low (<40K)")
                                        .when(F.col("annual_income") < 80000, "Medium (40-80K)")
                                        .when(F.col("annual_income") < 120000, "High (80-120K)")
                                        .otherwise("Very High (120K+)"))
            .withColumn("age_group", F.when(F.col("age") < 30, "<30").when(F.col("age") < 45, "30-44")
                                      .when(F.col("age") < 60, "45-59").otherwise("60+"))
            .select("customer_key", "full_name", "prefix", "first_name", "last_name", "birth_date", "age",
                    "age_group", "marital_status", "gender", "email", "annual_income", "income_band",
                    "total_children", "education_level", "occupation", "home_owner"))


def build_dim_product(products: DataFrame, subcats: DataFrame, cats: DataFrame) -> DataFrame:
    return (products.join(subcats, "product_subcategory_key", "left")
            .join(cats, "product_category_key", "left")
            .select("product_key", "sku", "product_name", "model_name", "description", "color", "size", "style",
                    "unit_cost", "unit_price", "subcategory_name", "category_name")
            .withColumn("category_name", F.coalesce("category_name", F.lit("Unknown")))
            .withColumn("subcategory_name", F.coalesce("subcategory_name", F.lit("Unknown"))))


def build_dim_territory(territories: DataFrame) -> DataFrame:
    return territories


def build_fact_sales(sales: DataFrame, products: DataFrame) -> DataFrame:
    p = products.select("product_key", "unit_cost", "unit_price")
    return (sales.join(F.broadcast(p), "product_key", "left")
            .withColumn("date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
            .withColumn("revenue", (F.col("order_quantity") * F.col("unit_price")).cast("decimal(18,4)"))
            .withColumn("cost", (F.col("order_quantity") * F.col("unit_cost")).cast("decimal(18,4)"))
            .withColumn("profit", (F.col("revenue") - F.col("cost")).cast("decimal(18,4)"))
            .withColumn("days_in_stock", F.datediff("order_date", "stock_date"))
            .select("order_number", "order_line_item", "date_key", "order_date", "product_key",
                    "customer_key", "territory_key", "order_quantity", "unit_price", "unit_cost",
                    "revenue", "cost", "profit", "days_in_stock"))


def build_fact_returns(returns: DataFrame, products: DataFrame) -> DataFrame:
    p = products.select("product_key", "unit_price")
    return (returns.join(F.broadcast(p), "product_key", "left")
            .withColumn("date_key", F.date_format("return_date", "yyyyMMdd").cast("int"))
            .withColumn("return_value", (F.col("return_quantity") * F.col("unit_price")).cast("decimal(18,4)"))
            .select("date_key", "return_date", "product_key", "territory_key", "return_quantity", "return_value"))
