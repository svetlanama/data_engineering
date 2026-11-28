"""Локальний стенд: завантажує CSV з FTP у MySQL-таблиці olympic_dataset."""
from urllib.request import urlretrieve

from pyspark.sql import SparkSession

from configs import SOURCE_DB, jdbc_options

FTP_URL = "https://ftp.goit.study/neoversity"
TABLES = ["athlete_bio", "athlete_event_results"]

spark = SparkSession.builder.appName("SeedMySQL").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for table in TABLES:
    path, _ = urlretrieve(f"{FTP_URL}/{table}.csv", f"/tmp/{table}.csv")
    df = spark.read.csv(path, header=True, escape='"')
    (
        df.write.format("jdbc")
        .options(**jdbc_options, dbtable=f"{SOURCE_DB}.{table}")
        .mode("overwrite")
        .save()
    )
    print(f"{SOURCE_DB}.{table}: {df.count():,} рядків")
