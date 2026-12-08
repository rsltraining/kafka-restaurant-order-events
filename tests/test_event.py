import json
import unittest

from app.event import OrderEvent


class OrderEventTests(unittest.TestCase):
    def test_create_builds_required_order_event(self) -> None:
        event = OrderEvent.create(
            restaurant_id="RESTAURANT-101",
            customer_name="Ari",
            items=[" Margherita Pizza ", "Lemonade"],
            order_id="order-test-1",
        )
        payload = json.loads(event.to_json_bytes())

        self.assertEqual(
            {
                "order_id",
                "restaurant_id",
                "customer_name",
                "items",
                "order_time",
                "order_status",
            },
            set(payload),
        )
        self.assertEqual(["Margherita Pizza", "Lemonade"], payload["items"])
        self.assertEqual("RESTAURANT-101", payload["restaurant_id"])

    def test_create_rejects_unknown_restaurant(self) -> None:
        with self.assertRaises(ValueError):
            OrderEvent.create("RESTAURANT-999", "Ari", ["Soup"])

    def test_consumer_rejects_malformed_event_schema(self) -> None:
        with self.assertRaises(ValueError):
            OrderEvent.from_json_bytes(b'{"order_id":"missing-fields"}')


if __name__ == "__main__":
    unittest.main()
