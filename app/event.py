import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


ALLOWED_RESTAURANTS = {"RESTAURANT-101", "RESTAURANT-102"}


@dataclass(frozen=True)
class OrderEvent:
    order_id: str
    restaurant_id: str
    customer_name: str
    items: list[str]
    order_time: str
    order_status: str

    @classmethod
    def create(
        cls,
        restaurant_id: str,
        customer_name: str,
        items: list[str],
        order_id: str | None = None,
    ) -> "OrderEvent":
        if restaurant_id not in ALLOWED_RESTAURANTS:
            raise ValueError(
                f"restaurant_id must be one of {', '.join(sorted(ALLOWED_RESTAURANTS))}"
            )
        if not customer_name.strip():
            raise ValueError("customer_name must not be empty")
        cleaned_items = [item.strip() for item in items if item.strip()]
        if not cleaned_items:
            raise ValueError("at least one non-empty item is required")

        return cls(
            order_id=order_id or str(uuid4()),
            restaurant_id=restaurant_id,
            customer_name=customer_name.strip(),
            items=cleaned_items,
            order_time=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            order_status="PLACED",
        )

    def to_json_bytes(self) -> bytes:
        return json.dumps(asdict(self), separators=(",", ":")).encode("utf-8")

    @classmethod
    def from_json_bytes(cls, value: bytes) -> dict[str, Any]:
        event = json.loads(value.decode("utf-8"))
        required_fields = {
            "order_id",
            "restaurant_id",
            "customer_name",
            "items",
            "order_time",
            "order_status",
        }
        if not isinstance(event, dict) or set(event) != required_fields:
            raise ValueError("order event does not match the required event schema")
        return event
