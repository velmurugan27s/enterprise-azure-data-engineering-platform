"""Orchestrates bronze -> silver -> gold. Used by notebooks (abfss paths) and local runs (file paths)."""
from pyspark.sql import SparkSession, DataFrame
from . import transformations as T
from . import quality_checks as Q


def read_csv(spark, path, encoding="UTF-8"):
    return (spark.read.option("header", True).option("encoding", encoding)
            .option("quote", '"').option("escape", '"').csv(path))


def write(df: DataFrame, path, fmt, mode="overwrite"):
    df.write.format(fmt).mode(mode).save(path)


def bronze_to_silver(spark, bronze, silver, fmt="delta"):
    r = lambda n, enc="UTF-8": read_csv(spark, f"{bronze}/{n}/", enc)
    t = {
        "calendar": T.clean_calendar(r("calendar")),
        "customers": T.clean_customers(r("customers", "ISO-8859-1")),  # source file is Latin-1
        "product_categories": T.clean_product_categories(r("product_categories")),
        "product_subcategories": T.clean_product_subcategories(r("product_subcategories")),
        "products": T.clean_products(r("products")),
        "territories": T.clean_territories(r("territories")),
        "sales": T.clean_sales(r("sales")),            # 2015 + 2016 + 2017 files unioned by the glob
        "returns": T.clean_returns(r("returns")),
    }
    checks = []
    checks += Q.check_unique(t["customers"], ["customer_key"], "customers")
    checks += Q.check_unique(t["products"], ["product_key"], "products")
    checks += Q.check_unique(t["sales"], ["order_number", "order_line_item"], "sales")
    checks += Q.check_not_null(t["sales"], ["order_date", "product_key", "customer_key", "territory_key"], "sales")
    checks += Q.check_fk(t["sales"], "product_key", t["products"], "product_key", "sales")
    checks += Q.check_fk(t["sales"], "customer_key", t["customers"], "customer_key", "sales")
    checks += Q.check_fk(t["sales"], "territory_key", t["territories"], "territory_key", "sales")
    checks += Q.check_fk(t["returns"], "product_key", t["products"], "product_key", "returns")
    Q.run_checks(checks)
    for name, df in t.items():
        write(df, f"{silver}/{name}", fmt)
    return t


def silver_to_gold(spark, silver, gold, fmt="parquet"):
    s = lambda n: spark.read.format("delta" if fmt == "delta" else fmt).load(f"{silver}/{n}")
    return silver_to_gold_df(
        {n: s(n) for n in ["calendar", "customers", "product_categories", "product_subcategories",
                           "products", "territories", "sales", "returns"]}, gold, fmt)


def silver_to_gold_df(s, gold, fmt="parquet"):
    g = {
        "dim_date": T.build_dim_date(s["calendar"]),
        "dim_customer": T.build_dim_customer(s["customers"]),
        "dim_product": T.build_dim_product(s["products"], s["product_subcategories"], s["product_categories"]),
        "dim_territory": T.build_dim_territory(s["territories"]),
        "fact_sales": T.build_fact_sales(s["sales"], s["products"]),
        "fact_returns": T.build_fact_returns(s["returns"], s["products"]),
    }
    for name, df in g.items():
        write(df, f"{gold}/{name}", fmt)
    return g
