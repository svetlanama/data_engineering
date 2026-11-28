import os

MY_NAME = "svitlana_moiseyenko"

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
EVENTS_TOPIC = f"{MY_NAME}_athlete_event_results"
OUTPUT_TOPIC = f"{MY_NAME}_athlete_enriched_agg"

SOURCE_DB = "olympic_dataset"
OUTPUT_TABLE = f"{MY_NAME}.athlete_enriched_agg"

jdbc_options = {
    "url": os.getenv("MYSQL_URL", "jdbc:mysql://mysql:3306"),
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": os.getenv("MYSQL_USER", "spark"),
    "password": os.getenv("MYSQL_PASSWORD", "spark"),
}
