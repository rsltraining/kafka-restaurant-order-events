import argparse
import json
import logging
import os
import signal
import sys
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message

from app.event import OrderEvent


SERVICE_GROUPS = {
    "kitchen": "kitchen-service",
    "inventory": "inventory-service",
    "notifications": "customer-notification-service",
}

stopping = False


def request_stop(signum: int, frame: Any) -> None:
    del signum, frame
    global stopping
    stopping = True


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consume restaurant order events.")
    parser.add_argument("--service", required=True, choices=sorted(SERVICE_GROUPS))
    return parser.parse_args()


def describe_order(service: str, event: dict[str, Any]) -> str:
    items = ", ".join(event["items"])
    if service == "kitchen":
        action = f"Kitchen ticket for {items}"
    elif service == "inventory":
        action = f"Inventory check for {items}"
    else:
        action = f"Order confirmation for {event['customer_name']}"
    return action


def process_message(service: str, message: Message) -> None:
    event = OrderEvent.from_json_bytes(message.value())
    print(
        json.dumps(
            {
                "service": service,
                "group": SERVICE_GROUPS[service],
                "action": describe_order(service, event),
                "order": event,
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
                "key": message.key().decode("utf-8") if message.key() else None,
            },
            indent=2,
        ),
        flush=True,
    )


def main() -> int:
    global stopping
    args = parse_args()
    service = args.service
    consumer = Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "group.id": SERVICE_GROUPS[service],
            "client.id": f"{service}-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "allow.auto.create.topics": False,
        }
    )
    topic = os.getenv("KAFKA_TOPIC", "restaurant.orders.created")
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.info("%s subscribing to %s as group %s", service, topic, SERVICE_GROUPS[service])
    consumer.subscribe([topic])
    exit_code = 0

    try:
        while not stopping:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())

            try:
                process_message(service, message)
                consumer.commit(message=message, asynchronous=False)
            except Exception:
                logging.exception(
                    "Failed processing %s partition %s offset %s; offset not committed",
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )
                exit_code = 1
                break
    except KeyboardInterrupt:
        stopping = True
    except KafkaException:
        logging.exception("Kafka consumer failed")
        exit_code = 1
    finally:
        consumer.close()
        logging.info("%s consumer stopped", service)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
