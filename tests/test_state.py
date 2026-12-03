import unittest

from warehouse.events import Event, InvalidEvent, avro_schema
from warehouse.state import make_plan


class InMemoryStock:
    def product(self, product_id):
        return 40, 4, {"A": (40, 4)}, 0

    def inventory(self, product_id, zone_id):
        return (40, 4, "supplier") if zone_id == "A" else (0, 0, None)

    def order(self, order_id):
        return {"status": "CREATED", "items": [
            {"product_id": "sku", "zone_id": "A", "quantity": 3},
        ]} if order_id == "existing" else None


class StockPlanTests(unittest.TestCase):
    def plan(self, kind, **fields):
        raw = {
            "event_id": "id", "event_type": kind, "product_id": "sku", "zone_id": "A",
            "timestamp": "2026-04-01T12:00:00+00:00", **fields,
        }
        return make_plan(Event.parse(raw, version=2), InMemoryStock())

    def test_move_updates_two_zones_and_preserves_totals(self):
        plan = self.plan("PRODUCT_MOVED", from_zone="A", to_zone="B", quantity=15)
        self.assertEqual(plan["zones"], [["sku", "A", 25, 4, "supplier"], ["sku", "B", 15, 0, None]])
        self.assertEqual(plan["products"][0][:3], ["sku", 40, 4])

    def test_completion_updates_reserved_only(self):
        plan = self.plan("ORDER_COMPLETED", order_id="existing")
        self.assertEqual(plan["zones"], [["sku", "A", 40, 1, "supplier"]])
        self.assertEqual(plan["order"]["status"], "COMPLETED")

    def test_order_combines_repeated_items(self):
        plan = self.plan("ORDER_CREATED", order_id="new", items=[
            {"product_id": "sku", "zone_id": "A", "quantity": 2},
            {"product_id": "sku", "zone_id": "A", "quantity": 3},
        ])
        self.assertEqual(plan["zones"], [["sku", "A", 35, 9, "supplier"]])

    def test_older_event_is_ignored(self):
        self.assertIsNone(self.plan("PRODUCT_RECEIVED", quantity=5,
                                    timestamp="1969-12-31T23:59:59+00:00"))

    def test_rejects_negative_quantity_or_balance(self):
        for quantity in (-5, 41):
            with self.subTest(quantity=quantity), self.assertRaises(InvalidEvent):
                self.plan("PRODUCT_SHIPPED", quantity=quantity)

    def test_inventory_count_allows_zero_and_preserves_reserves(self):
        plan = self.plan("INVENTORY_COUNTED", counted_quantity=0)
        self.assertEqual(plan["zones"], [["sku", "A", 0, 4, "supplier"]])

    def test_avro_evolution_adds_a_nullable_supplier(self):
        v1 = avro_schema(1)
        v2 = avro_schema(2)
        self.assertEqual(v1["fields"], v2["fields"][:-1])
        self.assertEqual(v2["fields"][-1],
                         {"name": "supplier_id", "type": ["null", "string"], "default": None})
        self.assertEqual(self.plan("PRODUCT_RECEIVED", quantity=5, supplier_id="new")["zones"],
                         [["sku", "A", 45, 4, "new"]])


if __name__ == "__main__":
    unittest.main()
