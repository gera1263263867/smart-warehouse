from dataclasses import dataclass
from datetime import datetime, timezone

TYPES = (
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

ITEM = {
    "type": "record",
    "name": "OrderItem",
    "fields": [
        {"name": "product_id", "type": "string"},
        {"name": "zone_id", "type": "string"},
        {"name": "quantity", "type": "long"},
    ],
}
OPTIONAL = {
    "product_id": "string", "zone_id": "string", "quantity": "long",
    "counted_quantity": "long", "from_zone": "string", "to_zone": "string",
    "order_id": "string", "items": {"type": "array", "items": ITEM},
}


def avro_schema(version):
    fields = [{"name": name, "type": "string"}
              for name in ("event_id", "event_type", "timestamp")]
    fields.extend({"name": name, "type": ["null", field_type], "default": None}
                  for name, field_type in OPTIONAL.items())
    if version == 2:
        fields.append({"name": "supplier_id", "type": ["null", "string"], "default": None})
    return {"type": "record", "name": "WarehouseEvent", "namespace": "edu.warehouse",
            "fields": fields}


class InvalidEvent(ValueError):
    def __init__(self, message, code="VALIDATION_ERROR"):
        super().__init__(message)
        self.code = code


def required_text(fields, key):
    value = fields.get(key)
    if not isinstance(value, str) or not value.strip():
        raise InvalidEvent(f"{key} must be a non-empty string")
    return value


def quantity(fields, key, minimum=1):
    value = fields.get(key)
    if type(value) is not int or not minimum <= value <= 2**63 - 1:
        raise InvalidEvent(f"{key} must be an integer >= {minimum}, got {value!r}")
    return value


@dataclass(frozen=True)
class Event:
    event_id: str
    kind: str
    time_us: int
    fields: dict
    supplier: str | None

    @classmethod
    def parse(cls, fields, version):
        event_id = required_text(fields, "event_id")
        kind = required_text(fields, "event_type")
        if kind not in TYPES:
            raise InvalidEvent(f"Unknown event_type {kind}")
        try:
            timestamp = datetime.fromisoformat(required_text(fields, "timestamp"))
            if timestamp.tzinfo is None:
                raise ValueError("timezone missing")
            delta = timestamp - EPOCH
        except ValueError as exc:
            raise InvalidEvent("timestamp must be ISO 8601 with timezone") from exc
        time_us = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
        supplier = fields.get("supplier_id") if version == 2 else None
        if supplier is not None:
            required_text(fields, "supplier_id")
        return cls(event_id, kind, time_us, fields, supplier)
