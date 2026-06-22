import os
from wal_listener import WalListener
from kafka import KafkaProducer
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Kafka Producer
# bootstrap_servers указывает на сервис 'kafka' в docker-compose.yml
producer = KafkaProducer(
    bootstrap_servers=[os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def process_wal_event(table_name, event_type, row_data, old_row_data):
    """Обработка событий WAL и отправка в Kafka."""
    message = {
        'table': table_name,
        'type': event_type,  # INSERT, UPDATE, DELETE
        'data': row_data,
        'old_data': old_row_data # Для UPDATE/DELETE
    }
    logger.info(f"Sending message to Kafka: {message}")
    producer.send(os.environ.get('KAFKA_TOPIC', 'db_changes'), message) # Отправляем в топик 'db_changes'

def main():
    # DSN указывает на сервис 'db' (PostgreSQL) в docker-compose.yml
    # Слот репликации будет создан вручную или через ENTRYPOINT в Dockerfile Postgres
    listener = WalListener(
        dsn=os.environ.get('DATABASE_URL', "postgresql://user:password@db:5432/partners_db"),
        slot_name=os.environ.get('WAL_REPLICATION_SLOT', 'partners_slot'),
        tables=['partners_section', 'partners_card'], # Имена таблиц Django
        callback=process_wal_event
    )
    logger.info("Starting WAL Listener...")
    listener.run()

if __name__ == '__main__':
    main()