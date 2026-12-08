import argparse
import json
import os
import sys
from typing import Any

from confluent_kafka import KafkaException, Producer

from app.event import OrderEvent


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish a restaurant order event to Kafka.")
    parser.add_argument(
        "--restaurant-id",
        required=True,
        choices=["RESTAURANT-101", "RESTAURANT-102"],
    )
    parser.add_argument("--customer-name", required=True)
    parser.add_argument(
        "--items",
        required=True,
        nargs="+",
        help='One or more items, e.g. --items "Margherita Pizza" "Lemonade"',
    )
    parser.add_argument("--order-id", help="Optional order ID; generated when omitted.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        event = OrderEvent.create(
            restaurant_id=args.restaurant_id,
            customer_name=args.customer_name,
            items=args.items,
            order_id=args.order_id,
        )
    except ValueError as error:
        print(f"Invalid order: {error}", file=sys.stderr)
        return 2

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "restaurant.orders.created")
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "restaurant-order-cli",
            "enable.idempotence": True,
        }
    )
    delivery_result: dict[str, Any] = {}

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            delivery_result["error"] = str(error)
            return
        delivery_result["metadata"] = {
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "key": message.key().decode("utf-8"),
        }

    try:
        producer.produce(
            topic=topic,
            key=event.restaurant_id.encode("utf-8"),
            value=event.to_json_bytes(),
            on_delivery=on_delivery,
        )
        remaining = producer.flush(timeout=15)
        if remaining:
            raise KafkaException(f"{remaining} message(s) were not delivered before timeout")
        if "error" in delivery_result:
            raise KafkaException(delivery_result["error"])
    except (KafkaException, BufferError) as error:
        print(f"Failed to publish order: {error}", file=sys.stderr)
        return 1

    print(
        json.dumps(
            {"event": json.loads(event.to_json_bytes()), **delivery_result["metadata"]},
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
