import argparse
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode
from urllib.request import urlopen

from cassandra import ConsistencyLevel, Unavailable
from cassandra.query import SimpleStatement
from confluent_kafka import Consumer, TopicPartition

from warehouse.config import DLQ, EVENTS, GROUP, KAFKA, SUBJECT
from warehouse.kafka_io import producer
from warehouse.producer import send
from warehouse.storage import Store
from warehouse.wire import registry

ZONE_A = "ZONE-A"
ZONE_B = "ZONE-B"


def until(check, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.5)
    raise AssertionError(f"Timed out: {check.__name__}")


def request(url):
    with urlopen(url, timeout=5) as response:
        return response.read()


class Demo:
    def __init__(self):
        self.store = Store().connect()
        self.producer = producer()
        self.offsets = Consumer({"bootstrap.servers": KAFKA, "group.id": GROUP})
        self.run_id = uuid.uuid4().hex[:10]

    def close(self):
        self.offsets.close()
        self.store.cluster.shutdown()

    def sku(self, label):
        return f"{self.run_id}-{label}"

    def committed(self, offset):
        result = self.offsets.committed([TopicPartition(EVENTS, 0)], timeout=4)[0]
        return not result.error and result.offset > offset

    def send(self, kind, product=None, *, version=1, wait=True, **fields):
        if product is not None:
            fields["product_id"] = product
        if kind not in ("PRODUCT_MOVED", "ORDER_CREATED", "ORDER_COMPLETED"):
            fields.setdefault("zone_id", ZONE_A)
        event, offset = send(self.producer, {"event_type": kind, **fields}, version)
        if wait:
            until(lambda: self.committed(offset))
        return event

    def assert_stock(self, sku, expected, zone=ZONE_A):
        assert self.store.inventory(sku, zone)[:2] == expected, (sku, zone, expected)

    def stock_cycle(self):
        sku = self.sku("cycle")
        self.send("PRODUCT_RECEIVED", sku, quantity=100)
        self.assert_stock(sku, (100, 0))
        assert self.store.product(sku)[:2] == (100, 0)
        self.send("PRODUCT_RESERVED", sku, quantity=30)
        self.assert_stock(sku, (70, 30))
        self.send("PRODUCT_MOVED", sku, from_zone=ZONE_A, to_zone=ZONE_B, quantity=20)
        self.assert_stock(sku, (50, 30))
        self.assert_stock(sku, (20, 0), ZONE_B)
        self.send("PRODUCT_SHIPPED", sku, quantity=10)
        self.assert_stock(sku, (40, 30))
        order_id = self.sku("order")
        second = self.sku("order-sku")
        self.send("PRODUCT_RECEIVED", second, quantity=10)
        self.send("ORDER_CREATED", order_id=order_id, items=[
            {"product_id": sku, "zone_id": ZONE_A, "quantity": 10},
            {"product_id": sku, "zone_id": ZONE_A, "quantity": 5},
            {"product_id": second, "zone_id": ZONE_A, "quantity": 6},
        ])
        self.assert_stock(sku, (25, 45))
        self.assert_stock(second, (4, 6))
        assert self.store.order(order_id)["status"] == "CREATED"
        self.send("ORDER_COMPLETED", order_id=order_id)
        self.assert_stock(sku, (25, 30))
        self.assert_stock(second, (4, 0))
        assert self.store.order(order_id)["status"] == "COMPLETED"
        self.send("PRODUCT_RELEASED", sku, quantity=5)
        self.assert_stock(sku, (30, 25))
        self.send("INVENTORY_COUNTED", sku, counted_quantity=27)
        self.assert_stock(sku, (27, 25))
        assert self.store.product(sku)[:2] == (47, 25)

    def duplicate(self):
        sku = self.sku("duplicate")
        event = self.send("PRODUCT_RECEIVED", sku, quantity=50)
        self.assert_stock(sku, (50, 0))
        _, offset = send(self.producer, event)
        until(lambda: self.committed(offset))
        self.assert_stock(sku, (50, 0))

    def projections(self):
        sku = self.sku("projections")
        self.send("PRODUCT_RECEIVED", sku, quantity=100)
        self.assert_stock(sku, (100, 0))
        assert self.store.product(sku)[:3] == (100, 0, {ZONE_A: (100, 0)})
        zone_view = self.store.execute("SELECT available_quantity,reserved_quantity "
                                       "FROM inventory_by_zone WHERE zone_id=? AND product_id=?",
                                       (ZONE_A, sku)).one()
        assert tuple(zone_view) == (100, 0)

    def stale(self):
        sku = self.sku("stale")
        base = datetime(2026, 4, 1, 12, tzinfo=timezone.utc)
        self.send("PRODUCT_RECEIVED", sku, quantity=100, timestamp=base.isoformat())
        latest = (base + timedelta(minutes=5)).isoformat()
        shipped = self.send("PRODUCT_SHIPPED", sku, quantity=20, timestamp=latest)
        event = self.send("PRODUCT_RECEIVED", sku, quantity=50,
                          timestamp=(base + timedelta(minutes=2)).isoformat())
        self.assert_stock(sku, (80, 0))
        assert self.store.journal(event["event_id"]).status == "STALE"
        tied = self.send("PRODUCT_RECEIVED", sku, quantity=5, timestamp=latest)
        assert tied["event_id"] != shipped["event_id"]
        self.assert_stock(sku, (80, 0))
        assert self.store.journal(tied["event_id"]).status == "STALE"

    def dlq(self):
        sku = self.sku("dlq")
        reader = Consumer({"bootstrap.servers": KAFKA, "group.id": self.sku("dlq-reader"),
                           "enable.auto.commit": False})
        try:
            partition = TopicPartition(DLQ, 0)
            _, partition.offset = reader.get_watermark_offsets(partition, timeout=5)
            reader.assign([partition])
            invalid = self.send("PRODUCT_SHIPPED", sku, quantity=-5)
            self.send("PRODUCT_RECEIVED", sku, quantity=9)
            self.assert_stock(sku, (9, 0))

            def read_matching():
                message = reader.poll(0.5)
                if message is not None and not message.error():
                    value = json.loads(message.value())
                    if value["original_event"] and value["original_event"]["event_id"] == invalid["event_id"]:
                        return value
                return None

            result = until(read_matching)
            assert result["original_event"]["quantity"] == -5
            assert result["error_code"] == "VALIDATION_ERROR"
            assert result["kafka_metadata"]["partition"] == 0
            assert result["error_reason"] and result["failed_at"]
            assert result["raw_payload_base64"]
        finally:
            reader.close()

    def avro_versions(self):
        before = self.sku("avro-v1")
        after = self.sku("avro-v2")
        legacy = self.send("PRODUCT_RECEIVED", before, quantity=12)
        current = self.send("PRODUCT_RECEIVED", after, quantity=19, version=2, supplier_id="SUP-001")
        self.send("PRODUCT_RECEIVED", before, quantity=3)
        assert self.store.inventory(before, ZONE_A) == (15, 0, None)
        assert self.store.inventory(after, ZONE_A) == (19, 0, "SUP-001")
        assert self.store.journal(legacy["event_id"]).supplier_id is None
        assert self.store.journal(current["event_id"]).supplier_id == "SUP-001"
        assert {1, 2}.issubset(registry(f"/subjects/{SUBJECT}/versions"))

    def replicas(self, phase):
        sku = os.environ["DEMO_SKU"]
        if phase == "cluster-before":
            self.send("PRODUCT_RECEIVED", sku, quantity=200)
            self.assert_stock(sku, (200, 0))
            return
        self.send("PRODUCT_SHIPPED", sku, quantity=50)
        self.assert_stock(sku, (150, 0))
        escaped = sku.replace("'", "''")
        query = f"SELECT available_quantity FROM inventory_by_product_zone WHERE product_id='{escaped}' AND zone_id='ZONE-A'"
        for level in (ConsistencyLevel.ONE, ConsistencyLevel.QUORUM):
            row = self.store.session.execute(SimpleStatement(query, consistency_level=level)).one()
            assert row.available_quantity == 150
            print(f"{ConsistencyLevel.value_to_name[level]}: available=150")
        try:
            self.store.session.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ALL))
        except Unavailable:
            print("ALL: unavailable with Cassandra node stopped")
        else:
            raise AssertionError("ALL unexpectedly succeeded with one replica stopped")

    def metrics(self):
        assert b'"status":"ok"' in request("http://consumer:8000/health")
        until(lambda: b'consumer_lag{' in request("http://consumer:8000/metrics"))
        for _ in range(10):
            sku = self.sku(uuid.uuid4().hex)
            self.send("PRODUCT_RECEIVED", sku, quantity=10)
            self.send("PRODUCT_SHIPPED", sku, quantity=1)
        body = request("http://consumer:8000/metrics")
        for metric in (b"events_processed_total", b"event_processing_duration_seconds_bucket",
                       b"cassandra_write_errors_total", b"consumer_lag"):
            assert metric in body, metric
        panels = json.loads(request("http://grafana:3000/api/dashboards/uid/smart-warehouse"))
        assert len(panels["dashboard"]["panels"]) >= 3

    def publish_backlog(self):
        for index in range(10):
            self.send("PRODUCT_RECEIVED", self.sku(f"lag-{index}"), quantity=1, wait=False)

        def alert_firing():
            result = json.loads(request("http://prometheus:9090/api/v1/alerts"))
            return any(alert["labels"].get("alertname") == "WarehouseConsumerLag"
                       and alert["state"] == "firing" for alert in result["data"]["alerts"])

        until(alert_firing)

    def lag_drained(self):
        def no_backlog():
            url = "http://prometheus:9090/api/v1/query?" + urlencode({"query": "consumer_lag"})
            result = json.loads(request(url))["data"]["result"]
            return bool(result) and all(float(item["value"][1]) == 0 for item in result)

        until(no_backlog)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Live warehouse verification")
    parser.add_argument("phase", nargs="?", default="base",
                        choices=["base", "cluster-before", "cluster-down", "metrics", "backlog", "drain"])
    args = parser.parse_args()
    demo = Demo()
    try:
        if args.phase == "base":
            for check in (demo.stock_cycle, demo.duplicate, demo.projections, demo.stale,
                          demo.dlq, demo.avro_versions):
                check()
                print(f"PASS {check.__name__}")
        elif args.phase.startswith("cluster-"):
            demo.replicas(args.phase)
        else:
            {"metrics": demo.metrics, "backlog": demo.publish_backlog, "drain": demo.lag_drained}[args.phase]()
        print(f"PASS {args.phase}")
    finally:
        demo.close()
