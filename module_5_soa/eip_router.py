import json
import logging
import pika

logging.basicConfig(level=logging.INFO, format="%(asctime)s [EIP-CONTENT-ROUTER] [%(levelname)s] %(message)s")


def main():
    credentials = pika.PlainCredentials("guest", "guest")
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost", credentials=credentials))
    channel = connection.channel()

    # deklaracja
    channel.queue_declare(queue="incoming_events", durable=True)
    channel.queue_declare(queue="critical_alerts_queue", durable=True)
    channel.queue_declare(queue="analytics_queue", durable=True)

    def route_message(ch, method, properties, body):
        data = json.loads(body.decode("utf-8"))
        priority = data.get("priority", "NORMAL").upper()
        event_id = data.get("event_id", "unknown")

        #  EIP Content-Based Router
        if priority == "CRITICAL":
            target_queue = "critical_alerts_queue"
        else:
            target_queue = "analytics_queue"

        ch.basic_publish(
            exchange="",
            routing_key=target_queue,
            body=json.dumps(data),
            properties=pika.BasicProperties(delivery_mode=2)
        )
        logging.info(f"Zdarzenie {event_id} [priority={priority}] -> przekierowano do '{target_queue}'")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="incoming_events", on_message_callback=route_message)

    logging.info("Content-Based Router uruchomiony. Oczekiwanie na wiadomości w 'incoming_events'...")
    channel.start_consuming()


if __name__ == "__main__":
    main()