# Q1: How often do teams recover from 10-, 15-, or 20-point deficits, during the 4th quarter and game time?
# Baseline scope: comeback rates by deficit at the end of Q3; not yet time-resolved within Q4.
import time
from pyspark.sql import functions as F
from spark_setup import get_spark, RAW, OUT, keep_ui_open

import os

spark = get_spark("q1_comebacks_optimized")

partitions = int(os.getenv("SHUFFLE_PARTITIONS", "8")) #fix 2: adjust shuffle partition count

spark.conf.set("spark.sql.shuffle.partitions", partitions)

print(f"Shuffle partitions: {partitions}")
print(f"AQE enabled: {spark.conf.get('spark.sql.adaptive.enabled')}")

start = time.time()

# 1. INGEST
plays = spark.read.parquet(f"{RAW}/nbastatsv3.parquet")

# 2. TRANSFORM
scores = (plays
    .select("gameId", "period",
            F.col("scoreHome").cast("int").alias("home"),
            F.col("scoreAway").cast("int").alias("away"))
    .filter(F.col("home").isNotNull()))

final = (scores.groupBy("gameId")
    .agg(F.max("home").alias("home_final"), F.max("away").alias("away_final")))

after_q3 = (scores.filter(F.col("period") <= 3).groupBy("gameId")
    .agg(F.max("home").alias("home_q3"), F.max("away").alias("away_q3")))

# 3. ANALYZE
games = (after_q3.join(F.broadcast(final), "gameId") #fix 1: broadcastjoin the small file
    .withColumn("deficit", F.abs(F.col("home_q3") - F.col("away_q3")))
    .filter(F.col("deficit") > 0)
    .withColumn("comeback",
        ((F.col("home_q3") < F.col("away_q3")) & (F.col("home_final") > F.col("away_final"))) |
        ((F.col("away_q3") < F.col("home_q3")) & (F.col("away_final") > F.col("home_final")))))

result = (games
    .withColumn("deficit_bucket", F.least(F.floor(F.col("deficit") / 5) * 5, F.lit(20)))
    .groupBy("deficit_bucket")
    .agg(F.count("*").alias("games"),
         F.sum(F.col("comeback").cast("int")).alias("comebacks"))
    .withColumn("comeback_rate", F.round(F.col("comebacks") / F.col("games"), 3))
    .orderBy("deficit_bucket"))

# 4. WRITE
print("===== PHYSICAL PLAN =====")
result.explain(mode="formatted")
result.write.mode("overwrite").parquet(f"{OUT}/q1_comebacks_optimized_{partitions}")
print(f"===== TOTAL TIME: {time.time() - start:.1f} seconds =====")

spark.read.parquet(f"{OUT}/q1_comebacks_optimized_{partitions}").orderBy("deficit_bucket").show()
keep_ui_open(spark)
