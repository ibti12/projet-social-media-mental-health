from kafka import KafkaConsumer
import json
from clickhouse_driver import Client

consumer = KafkaConsumer(
    'mental-health-topic',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='mental-health-group'
)

client = Client(
    host='localhost',
    port=9000,
    user='default',
    password=''  # Vide avec ton users.xml
)

print("Kafka → ClickHouse démarré – En attente de messages...")

for message in consumer:
    data = message.value

    client.execute("""
        INSERT INTO streaming_db.mental_health_raw (
            person_name, age, date, gender, platform, daily_screen_time_min, social_media_time_min,
            negative_interactions_count, positive_interactions_count, sleep_hours, physical_activity_min,
            anxiety_level, stress_level, mood_level, mental_state
        ) VALUES
    """, [(
        data.get('person_name', ''),
        data.get('age', 0),
        data.get('date', '2025-01-01'),
        data.get('gender', ''),
        data.get('platform', ''),
        data.get('daily_screen_time_min', 0),
        data.get('social_media_time_min', 0),
        data.get('negative_interactions_count', 0),
        data.get('positive_interactions_count', 0),
        data.get('sleep_hours', 0.0),
        data.get('physical_activity_min', 0),
        data.get('anxiety_level', 0),
        data.get('stress_level', 0),
        data.get('mood_level', 0),
        data.get('mental_state', '')
    )])

    print(f"Inséré {data.get('person_name')} - mental_state: {data.get('mental_state')}")

consumer.close()