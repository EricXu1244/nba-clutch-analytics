import time
from pathlib import Path
from pyspark.sql import SparkSession

BASE = Path(__file__).resolve().parent

# Local Parquet datasets
RAW = (BASE / "data" / "raw").as_uri()

# Local persistent output
OUT = (BASE / "output" / "baseline").as_uri()

KEEP_UI_OPEN_SECONDS = 30

def get_spark(name):
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName(name)
        .config("spark.driver.memory", "3g")
        .config("spark.ui.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def keep_ui_open(spark):
    print(
        f"Spark UI available at {spark.sparkContext.uiWebUrl} "
        f"for {KEEP_UI_OPEN_SECONDS} seconds."
    )
    time.sleep(KEEP_UI_OPEN_SECONDS)
    spark.stop()