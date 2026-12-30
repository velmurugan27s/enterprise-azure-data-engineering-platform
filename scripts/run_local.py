"""Run the whole bronze->silver->gold pipeline locally on the CSVs (no Azure needed).
Usage: python scripts/run_local.py <folder_with_csvs> <output_dir>"""
import sys, shutil, pathlib, json
from pyspark.sql import SparkSession
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "databricks"))
from src import pipeline

src, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
bronze = out / "bronze"; shutil.rmtree(out, ignore_errors=True)
for e in json.load(open(pathlib.Path(__file__).resolve().parents[1] / "config/sources.json")):
    d = bronze / e["entity"]; d.mkdir(parents=True, exist_ok=True)
    shutil.copy(src / e["file_name"], d / e["file_name"])
spark = SparkSession.builder.master("local[2]").appName("aw").config("spark.sql.shuffle.partitions", "4").getOrCreate()
silver = pipeline.bronze_to_silver(spark, str(bronze), str(out / "silver"), fmt="parquet")
gold = pipeline.silver_to_gold_df(silver, str(out / "gold"), fmt="parquet")
for n, df in gold.items(): print(n, df.count())
fs = gold["fact_sales"]
from pyspark.sql import functions as F
print(fs.agg(F.sum("revenue").alias("rev"), F.sum("cost").alias("cost"), F.sum("profit").alias("profit")).collect())
