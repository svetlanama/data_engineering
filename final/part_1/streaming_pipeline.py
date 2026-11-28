from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp, from_json, struct, to_json

from configs import (
    BOOTSTRAP_SERVERS,
    EVENTS_TOPIC,
    OUTPUT_TABLE,
    OUTPUT_TOPIC,
    SOURCE_DB,
    jdbc_options,
)

spark = (
    SparkSession.builder.appName("AthleteStreamingPipeline")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def read_mysql_table(table):
    """Зчитує таблицю з MySQL-бази olympic_dataset."""
    return (
        spark.read.format("jdbc")
        .options(**jdbc_options, dbtable=f"{SOURCE_DB}.{table}")
        .load()
    )


def write_to_kafka(df, topic):
    """Записує кожен рядок DataFrame у Kafka-топік як JSON."""
    (
        df.select(to_json(struct("*")).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("topic", topic)
        .save()
    )


# Етап 1: зчитування фізичних показників атлетів з MySQL
athlete_bio = read_mysql_table("athlete_bio")

# Етап 2: фільтрація рядків, де зріст або вага порожні чи не є числами
athlete_bio = (
    athlete_bio.withColumns(
        {name: col(name).cast("double") for name in ["height", "weight"]}
    )
    .dropna(subset=["height", "weight"])
    .select("athlete_id", "sex", "country_noc", "height", "weight")
)

# Етап 3.1: зчитування результатів змагань з MySQL і запис у Kafka-топік
event_results = read_mysql_table("athlete_event_results")
write_to_kafka(event_results, EVENTS_TOPIC)

# Етап 3.2: зчитування результатів з Kafka-топіку, JSON -> колонки DataFrame
events_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", EVENTS_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 100_000)
    .load()
    .select(from_json(col("value").cast("string"), event_results.schema).alias("event"))
    .select("event.*")
)

# Етап 4: об'єднання результатів змагань з біологічними даними за athlete_id
enriched = events_stream.drop("country_noc").join(athlete_bio, "athlete_id")

# Етап 5: середні зріст і вага для кожного виду спорту, медалі, статі та країни
aggregated = (
    enriched.groupBy("sport", "medal", "sex", "country_noc")
    .agg(avg("height").alias("avg_height"), avg("weight").alias("avg_weight"))
    .withColumn("timestamp", current_timestamp())
)


def write_batch(batch_df, batch_id):
    """Записує мікробатч у вихідний Kafka-топік і в базу даних."""
    batch_df.persist()

    # Етап 6.а): запис у вихідний Kafka-топік
    write_to_kafka(batch_df, OUTPUT_TOPIC)

    # Етап 6.b): запис у базу даних
    (
        batch_df.write.format("jdbc")
        .options(**jdbc_options, dbtable=OUTPUT_TABLE)
        .mode("append")
        .save()
    )

    print(f"Батч {batch_id}: {batch_df.count():,} рядків -> {OUTPUT_TOPIC}, {OUTPUT_TABLE}")
    batch_df.unpersist()


# Етап 6: стрим даних через forEachBatch
query = (
    aggregated.writeStream.outputMode("update")
    .foreachBatch(write_batch)
    .option("checkpointLocation", "/tmp/checkpoints/athlete_enriched_agg")
    .start()
)
query.awaitTermination()
