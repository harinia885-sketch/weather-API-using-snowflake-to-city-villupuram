
import json
import time
import snowflake.connector
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# Kafka Consumer with retry
while True:
    try:
        consumer = KafkaConsumer(
            'weather',
            bootstrap_servers=["weather-kafka:9092"],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='weather-group'
        )
        print("Connected to Kafka!")
        break

    except NoBrokersAvailable:
        print("Kafka not ready, retrying in 5 seconds...")
        time.sleep(5)

print("Kafka Connected")

# Snowflake Connection
while True:
    try:
        conn = snowflake.connector.connect(
            user='HARINI',
            password='Ice2006@@harini179@',
            account='SNPZCQJ-DH96439',
            warehouse='COMPUTE_WH',
            database='SNOWFLAKE_SAMPLE_DATA',
            schema='PUBLIC'
        )

        cur = conn.cursor()
        cur.execute("USE DATABASE WEATHER_DB")
        cur.execute("USE SCHEMA PUBLIC")
        print("Connected to Snowflake!")
        print("Connected to Snowflake!")
        break

    except Exception as e:
        print("Snowflake Error:", e)
        print("Retrying in 5 seconds...")
        time.sleep(5)

# Create table if not exists
cur.execute("""
CREATE TABLE IF NOT EXISTS WEATHER_DATA (
    ID INTEGER AUTOINCREMENT,
    CITY STRING,
    TEMPERATURE FLOAT,
    CONDITION STRING,
    CREATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
""")

print("Table Ready")
print("Starting Consumer Loop...")

# Consume messages
for message in consumer:

    print("Message received:", message.value)

    weather = message.value

    try:
        city = weather["location"]["name"]
        temp = weather["current"]["temp_c"]
        condition = weather["current"]["condition"]["text"]

        cur.execute(
            """
            INSERT INTO WEATHER_DATA
            (CITY, TEMPERATURE, CONDITION)
            VALUES (%s, %s, %s)
            """,
            (city, temp, condition)
        )

        conn.commit()

        print(f"Inserted: {city}, {temp}, {condition}")

    except Exception as e:
        print("Insert Error:", e)

