import os
from urllib.request import urlretrieve

from pyspark.sql import SparkSession

FTP_URL = "https://ftp.goit.study/neoversity"
TABLES = ["athlete_bio", "athlete_event_results"]

spark = SparkSession.builder.appName("LandingToBronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

os.makedirs("landing", exist_ok=True)

for table in TABLES:
    # Етап 1.1: завантаження csv-файлу з FTP-сервера в landing zone
    landing_path, _ = urlretrieve(f"{FTP_URL}/{table}.csv", f"landing/{table}.csv")

    # Етап 1.2: читання csv за допомогою Spark і збереження в parquet
    df = spark.read.csv(landing_path, header=True, inferSchema=True, escape='"')
    df.write.mode("overwrite").parquet(f"bronze/{table}")

    print(f"bronze/{table}: {df.count():,} рядків")
    df.show(10)
