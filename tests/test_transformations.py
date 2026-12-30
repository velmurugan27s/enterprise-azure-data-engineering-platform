import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "databricks"))
import pytest
from pyspark.sql import SparkSession
from src import transformations as T


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    yield s
    s.stop()


def test_clean_customers(spark):
    df = spark.createDataFrame(
        [(1, "MR.", "JON", "yang", "4/8/1966", "m", "M", "Jon@X.com ", "$90,000 ", 2, "Bachelors", "Professional", "y"),
         (1, "MR.", "JON", "yang", "4/8/1966", "m", "M", "Jon@X.com ", "$90,000 ", 2, "Bachelors", "Professional", "y"),
         (2, None, "ann", "lee", "1/2/1980", "S", None, "a@x.com", "$10,000", 0, "High School", "Manual", "N")],
        "CustomerKey int, Prefix string, FirstName string, LastName string, BirthDate string, MaritalStatus string,"
        "Gender string, EmailAddress string, AnnualIncome string, TotalChildren int, EducationLevel string,"
        "Occupation string, HomeOwner string")
    out = {r.customer_key: r for r in T.clean_customers(df).collect()}
    assert len(out) == 2                      # duplicate removed
    assert out[1].annual_income == 90000      # "$90,000 " parsed
    assert out[1].first_name == "Jon" and out[1].last_name == "Yang"
    assert out[1].email == "jon@x.com"
    assert out[2].prefix == "UNKNOWN" and out[2].gender == "U"


def test_clean_products_placeholders(spark):
    df = spark.createDataFrame([(1, 5, "A", "N", "M", "d", None, "0", "0", 10.0, 25.0)],
        "ProductKey int, ProductSubcategoryKey int, ProductSKU string, ProductName string, ModelName string,"
        "ProductDescription string, ProductColor string, ProductSize string, ProductStyle string,"
        "ProductCost double, ProductPrice double")
    r = T.clean_products(df).collect()[0]
    assert (r.color, r.size, r.style) == ("N/A", "N/A", "N/A")


def test_fact_sales_math(spark):
    sales = spark.createDataFrame([("1/5/2016", "1/1/2010", "SO1", 1, 1, 1, 1, 2),
                                   ("1/5/2016", "1/1/2010", "SO1", 1, 1, 1, 1, 2),   # duplicate line
                                   ("1/5/2016", "1/1/2010", "SO2", 1, 1, 1, 1, 0)],  # zero qty dropped
        "OrderDate string, StockDate string, OrderNumber string, ProductKey int, CustomerKey int,"
        "TerritoryKey int, OrderLineItem int, OrderQuantity int")
    prod = spark.createDataFrame([(1, 5, "A", "N", "M", "d", "Red", "0", "0", 10.0, 25.0)],
        "ProductKey int, ProductSubcategoryKey int, ProductSKU string, ProductName string, ModelName string,"
        "ProductDescription string, ProductColor string, ProductSize string, ProductStyle string,"
        "ProductCost double, ProductPrice double")
    fs = T.build_fact_sales(T.clean_sales(sales), T.clean_products(prod)).collect()
    assert len(fs) == 1
    r = fs[0]
    assert float(r.revenue) == 50.0 and float(r.cost) == 20.0 and float(r.profit) == 30.0
    assert r.date_key == 20160105


def test_dim_date(spark):
    cal = T.clean_calendar(spark.createDataFrame([("1/1/2015",)], "Date string"))
    r = T.build_dim_date(cal).collect()[0]
    assert r.date_key == 20150101 and r.year == 2015 and r.month_name == "January" and r.day_name == "Thursday"
