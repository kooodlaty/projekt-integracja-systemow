import json
import time
import logging
from datetime import datetime, timezone
import pika
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker

logging.basicConfig(level=logging.INFO, format="%(asctime)s [TARGET-SERVICE-DB] [%(levelname)s] %(message)s")

DATABASE_URL = "postgresql://admin:secretpassword@localhost:5432/integration_db"
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()


class ProcessedEvent(Base):
    __tablename__ = "integration_events"
    id = Column(Integer, primary_key=True, index=True)
    event_id = Column(String(100), unique=True, nullable=False)
    event_type = Column(String(50), nullable=False)
    priority = Column(String(20), nullable=False)
    sku = Column(String(50), nullable=False)
    value = Column(Float, nullable=False)
    source_queue = Column(String(50), nullable=False)
    processed_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)

MAX_RETRIES = 3


def save_to_database(data: dict, source_queue: str):
    # Symulacja awarii wezla
    if data.get("simulate_failure") is True:
        raise RuntimeError("Symulowana awaria połączenia z węzłem docelowym!")

    db = SessionLocal()
    try:
        exists = db.query(ProcessedEvent).filter_by(event_id=data["event_id"]).first()
        if not exists:
            record = ProcessedEvent(
                event_id=data["event_id"],
                event_type=data["event_type"],
                priority=data["priority"],
                sku=data["sku"],
                value=float(data["value"]),
                source_queue=source_queue
            )
            db.add(record)
            db.commit()
    finally:
        db.close()


def main():
    credentials = pika.PlainCredentials("guest", "guest")
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost", credentials=credentials))
    channel = connection.channel()

    channel.queue_declare(queue="critical_alerts_queue", durable=True)
    channel.queue_declare(queue="analytics_queue", durable=True)
    channel.queue_declare(queue="dead_letter_queue", durable=True)

    def make_callback(queue_name: str):
        def callback(ch, method, properties, body):
            data = json.loads(body.decode("utf-8"))
            event_id = data.get("event_id", "unknown")
            retry_count = data.get("retry_count", 0)

            try:
                save_to_database(data, queue_name)
                logging.info(f"Zapisano w PostgreSQL zdarzenie {event_id} z kolejki '{queue_name}'")
                ch.basic_ack(delivery_tag=method.delivery_tag)

            except Exception as exc:
                retry_count += 1
                if retry_count <= MAX_RETRIES:
                    logging.warning(
                        f"[RETRY {retry_count}/{MAX_RETRIES}] Błąd przetwarzania {event_id}: {exc}. "
                        f"Ponawiam za 2 sekundy..."
                    )
                    time.sleep(2)
                    data["retry_count"] = retry_count
                    ch.basic_publish(
                        exchange="",
                        routing_key=queue_name,
                        body=json.dumps(data),
                        properties=pika.BasicProperties(delivery_mode=2)
                    )
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                else:
                    logging.error(
                        f"[DLQ] Wyczerpano {MAX_RETRIES} próby dla {event_id}. Przenoszę do 'dead_letter_queue'!"
                    )
                    ch.basic_publish(
                        exchange="",
                        routing_key="dead_letter_queue",
                        body=json.dumps(data),
                        properties=pika.BasicProperties(delivery_mode=2)
                    )
                    ch.basic_ack(delivery_tag=method.delivery_tag)

        return callback

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="critical_alerts_queue", on_message_callback=make_callback("critical_alerts_queue"))
    channel.basic_consume(queue="analytics_queue", on_message_callback=make_callback("analytics_queue"))

    logging.info("Serwis docelowy uruchomiony (nasłuchuje na 'critical_alerts_queue' i 'analytics_queue')...")
    channel.start_consuming()


if __name__ == "__main__":
    main()