# Фінальний проєкт. Data Engineering

Дві частини: стримінговий пайплайн (MySQL → Kafka → Spark Structured Streaming → Kafka + MySQL) і batch data lake (landing → bronze → silver → gold) під керуванням Airflow.

## Структура

| Файл | Призначення |
|---|---|
| `part_1/streaming_pipeline.py` | Частина 1, етапи 1–6: стримінговий пайплайн |
| `part_1/configs.py` | Підключення до Kafka та MySQL, імена топіків і таблиць |
| `part_1/seed_mysql.py` | Локальний стенд: завантаження CSV з FTP у `olympic_dataset` |
| `part_2/landing_to_bronze.py` | Частина 2, етап 1: FTP → csv → `bronze/{table}` |
| `part_2/bronze_to_silver.py` | Частина 2, етап 2: чистка тексту, дедублікація → `silver/{table}` |
| `part_2/silver_to_gold.py` | Частина 2, етап 3: join, середні значення → `gold/avg_stats` |
| `part_2/project_solution.py` | Частина 2, етап 4: Airflow DAG |
| `docker-compose.yaml`, `airflow/`, `mysql-init/` | Локальний стенд: MySQL 8.4, Kafka 3.9, Spark 3.5.3, Airflow 2.10 |

Проєкт виконано на локальному стенді. Таблиці `olympic_dataset.athlete_bio` та `olympic_dataset.athlete_event_results` у MySQL наповнено повними даними з `https://ftp.goit.study/neoversity/`. Для запуску на навчальному сервері достатньо задати `MYSQL_URL`, `MYSQL_USER`, `MYSQL_PASSWORD` і `KAFKA_BOOTSTRAP_SERVERS`.

## Запуск

```bash
docker compose up -d --build                       # MySQL, Kafka, Airflow (http://localhost:8081)

# Частина 1
docker compose run --rm spark seed_mysql.py        # наповнення olympic_dataset
docker compose run --rm spark streaming_pipeline.py

# Частина 2
docker exec airflow-fp airflow dags trigger svitlana_moiseyenko_fp_datalake
```

## Частина 1. Streaming Pipeline

| Етап | Що робить `streaming_pipeline.py` |
|---|---|
| 1 | Читає `olympic_dataset.athlete_bio` з MySQL через JDBC |
| 2 | Приводить `height` і `weight` до `double` та відкидає рядки, де значення порожнє або не число (наприклад, `70-75`) |
| 3 | Читає `athlete_event_results` з MySQL, записує в топік `svitlana_moiseyenko_athlete_event_results`, читає його стримом і розгортає JSON у колонки |
| 4 | Об'єднує стрим результатів з біологічними даними за `athlete_id` |
| 5 | Рахує `avg_height` і `avg_weight` для кожної комбінації `sport`, `medal`, `sex`, `country_noc`, додає `timestamp` |
| 6 | Через `foreachBatch` пише кожен мікробатч у топік `svitlana_moiseyenko_athlete_enriched_agg` (6.а) і таблицю `svitlana_moiseyenko.athlete_enriched_agg` (6.b) |

`medal = NULL` означає відсутність медалі. Стрим працює в режимі `update` по 100 000 повідомлень на тригер: кожен мікробатч дописує оновлені середні для груп, які в ньому змінилися.

### Результати

Зображення 1 і 2 — текстовий вивід реальних команд, відрендерений у картинку.

**1. Дані в базі даних** — `svitlana_moiseyenko.athlete_enriched_agg`

![database](screenshots/1_database.png)

**2. Дані з вихідного Kafka-топіку**

![kafka](screenshots/2_kafka_topic.png)

## Частина 2. Batch Data Lake

| Етап | Файл | Що робить |
|---|---|---|
| 1 | `landing_to_bronze.py` | Завантажує csv з FTP у `landing/`, читає Spark-ом і зберігає parquet у `bronze/{table}` |
| 2 | `bronze_to_silver.py` | Чистить усі текстові колонки, прибирає дублікати, пише в `silver/{table}` |
| 3 | `silver_to_gold.py` | Join за `athlete_id`, середні `weight` і `height` за `sport`, `medal`, `sex`, `country_noc`, колонка `timestamp`, запис у `gold/avg_stats` |
| 4 | `project_solution.py` | DAG `svitlana_moiseyenko_fp_datalake`: три `SparkSubmitOperator` послідовно |

Функція чистки залишає літери, цифри, `, . " '`, а також пробіл і дефіс. Пробіл і дефіс додано до набору з конспекту, щоб не склеювати слова (`Table Tennis`) і не перетворювати діапазон ваги `70-75` на число `7075`.

### Результати

**3. Граф відпрацьованого DAG**

![dag](screenshots/3_dag_graph.jpg)

**4. `landing_to_bronze`** — `bronze/athlete_event_results`, 316 834 рядки

![bronze](screenshots/4_landing_to_bronze_log.jpg)

**5. `bronze_to_silver`** — `silver/athlete_event_results`, 315 626 рядків після дедублікації

![silver](screenshots/5_bronze_to_silver_log.jpg)

**6. `silver_to_gold`** — `gold/avg_stats`, 10 905 рядків

![gold](screenshots/6_silver_to_gold_log.jpg)

## Висновки

- Стрим обробив 316 834 повідомлення за 4 мікробатчі й записав 13 142 рядки в Kafka та MySQL; унікальних груп — 10 905.
- Batch-пайплайн дав ті самі 10 905 груп у `gold/avg_stats`, тобто обидві частини узгоджені між собою.
- Зі 155 861 атлета числові зріст і вагу мають близько 104 тис.; решту відфільтровано на етапі 2.
- Дедублікація в silver прибрала 1 208 повних дублікатів у `athlete_event_results`; в `athlete_bio` дублікатів немає.
