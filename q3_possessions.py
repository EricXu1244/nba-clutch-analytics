# Q3: Which kind of possession has the most impact in scoring or sways the momentum the most, and does that change in the late-and-close games?
# Baseline scope: field-goal points per possession by STARTTYPE and close Q4/OT; no momentum metric, free throws, or five-minute filter yet.
import time
from pyspark.sql import functions as F
from spark_setup import get_spark, RAW, OUT, keep_ui_open

spark = get_spark("q3_possessions")
start = time.time()

# 1. INGEST
poss = spark.read.parquet(f"{RAW}/pbpstats.parquet")

# 2. TRANSFORM
poss = (poss
    .withColumn("points", 2 * F.col("FG2M") + 3 * F.col("FG3M"))
    .withColumn("late_and_close",
        (F.col("PERIOD") >= 4) & (F.abs(F.col("STARTSCOREDIFFERENTIAL")) <= 5)))

# 3. ANALYZE
result = (poss.groupBy("STARTTYPE", "late_and_close")
    .agg(F.count("*").alias("possessions"),
         F.round(F.avg("points"), 3).alias("points_per_poss"))
    .orderBy("STARTTYPE", "late_and_close"))

# 4. WRITE
print("===== PHYSICAL PLAN =====")
result.explain(mode="formatted")
result.write.mode("overwrite").parquet(f"{OUT}/q3_possessions")
print(f"===== TOTAL TIME: {time.time() - start:.1f} seconds =====")

spark.read.parquet(f"{OUT}/q3_possessions").orderBy("STARTTYPE", "late_and_close").show(40, truncate=False)
keep_ui_open(spark)
