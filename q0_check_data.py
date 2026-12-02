
from spark_setup import get_spark, RAW

spark = get_spark("q0_check_data")

total = 0

for table in ["nbastatsv3", "pbpstats", "shotdetail", "matchups"]:
    df = spark.read.parquet(f"{RAW}/{table}.parquet")

    n = df.count()
    total += n

    print(f"\n===== {table}: {n:,} rows =====")

    print("\n--- Schema ---")
    df.printSchema()

    print("\n--- Column Names ---")
    print(df.columns)

    print("\n--- Sample Records ---")
    df.show(5, vertical=True, truncate=False)

print(f"\n===== TOTAL ROWS: {total:,} (expected 39,187,647) =====")

spark.stop()
