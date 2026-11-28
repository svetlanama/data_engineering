from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_replace
from pyspark.sql.types import StringType

TABLES = ["athlete_bio", "athlete_event_results"]
FORBIDDEN_CHARS = r"""[^a-zA-Z0-9,."' -]"""

spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def clean_text_columns(df):
    """Видаляє з усіх текстових колонок символи поза дозволеним набором."""
    text_columns = [
        field.name for field in df.schema.fields if isinstance(field.dataType, StringType)
    ]
    return df.withColumns(
        {name: regexp_replace(name, FORBIDDEN_CHARS, "") for name in text_columns}
    )


for table in TABLES:
    # Етап 2.1: зчитування таблиці bronze
    df = spark.read.parquet(f"bronze/{table}")

    # Етапи 2.2-2.3: чистка тексту та дедублікація рядків
    df = clean_text_columns(df).dropDuplicates()

    # Етап 2.4: запис таблиці в silver
    df.write.mode("overwrite").parquet(f"silver/{table}")

    print(f"silver/{table}: {df.count():,} рядків")
    df.show(10)
