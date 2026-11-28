from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp

spark = SparkSession.builder.appName("SilverToGold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Етап 3.1: зчитування таблиць silver
athlete_bio = spark.read.parquet("silver/athlete_bio")
event_results = spark.read.parquet("silver/athlete_event_results")

athlete_bio = athlete_bio.withColumns(
    {name: col(name).cast("double") for name in ["height", "weight"]}
).dropna(subset=["height", "weight"])

# Етап 3.2: join за колонкою athlete_id
joined = event_results.drop("country_noc").join(athlete_bio, "athlete_id")

# Етапи 3.3-3.4: середні weight і height для кожної комбінації та часова мітка
avg_stats = (
    joined.groupBy("sport", "medal", "sex", "country_noc")
    .agg(avg("weight").alias("avg_weight"), avg("height").alias("avg_height"))
    .withColumn("timestamp", current_timestamp())
)

# Етап 3.5: запис у gold
avg_stats.write.mode("overwrite").parquet("gold/avg_stats")

print(f"gold/avg_stats: {avg_stats.count():,} рядків")
avg_stats.show(10)
