# Q2: Clutch performance: what players are the most impactful players through shooting, turnovers, and defensive plays during the final five minutes of NBA games?
# Baseline scope: field-goal shooting only; turnovers and defensive plays not yet included.

import time
from pyspark.sql import functions as F
from spark_setup import get_spark, RAW, OUT, keep_ui_open

spark = get_spark("q2_clutch_shooters")
start = time.time()

# 1. INGEST
shots = spark.read.parquet(f"{RAW}/shotdetail.parquet")

# 2. TRANSFORM
clutch = shots.filter((F.col("PERIOD") >= 4) & (F.col("MINUTES_REMAINING") < 5)
    & (F.col("SHOT_ATTEMPTED_FLAG") == 1)
    & F.col("SHOT_TYPE").isin("2PT Field Goal", "3PT Field Goal"))

# 3. ANALYZE
players = (clutch.groupBy("PLAYER_NAME")
    .agg(F.count("*").alias("shots"),
         F.sum("SHOT_MADE_FLAG").alias("makes"),
         F.sum(F.when(F.col("SHOT_TYPE") == "3PT Field Goal",
                      F.col("SHOT_MADE_FLAG")).otherwise(0)).alias("three_makes"))
    .filter(F.col("shots") >= 400)
    .withColumn("efg_pct", F.round(
        (F.col("makes") + 0.5 * F.col("three_makes")) / F.col("shots"), 3))
    .orderBy(F.desc("efg_pct")))

# 4. WRITE
print("===== PHYSICAL PLAN =====")
players.explain(mode="formatted")
players.write.mode("overwrite").parquet(f"{OUT}/q2_clutch_shooters_efg")
print(f"===== TOTAL TIME: {time.time() - start:.1f} seconds =====")

spark.read.parquet(f"{OUT}/q2_clutch_shooters_efg").orderBy(F.desc("efg_pct")).show(20, truncate=False)
keep_ui_open(spark)
