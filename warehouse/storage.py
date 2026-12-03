import json

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy, FallthroughRetryPolicy
from cassandra.query import BatchStatement, BatchType

from .config import CASSANDRA

QUORUM = ConsistencyLevel.QUORUM
# Projection timestamps preserve Kafka order across retries and machine clock resets.
OFFSET_EPOCH_US = 1_700_000_000_000_000


class Store:
    def __init__(self):
        self.cluster = Cluster(
            CASSANDRA, load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc1"),
            default_retry_policy=FallthroughRetryPolicy(), connect_timeout=5,
            protocol_version=4,
        )
        self.statements = {}

    def connect(self):
        self.session = self.cluster.connect("warehouse")
        return self

    def execute(self, query, values=()):
        statement = self.prepare(query)
        return self.session.execute(statement, values, timeout=8)

    def prepare(self, query):
        if query not in self.statements:
            statement = self.session.prepare(query)
            statement.consistency_level = QUORUM
            self.statements[query] = statement
        return self.statements[query]

    def product(self, product_id):
        rows = list(self.execute("SELECT * FROM inventory_by_product WHERE product_id=?", (product_id,)))
        if not rows:
            return 0, 0, {}, None
        first = rows[0]
        zones = {row.zone_id: (row.available_quantity, row.reserved_quantity)
                 for row in rows if row.zone_id is not None}
        return first.total_available, first.total_reserved, zones, first.last_event_us

    def inventory(self, product_id, zone_id):
        row = self.execute(
            "SELECT available_quantity,reserved_quantity,supplier_id "
            "FROM inventory_by_product_zone WHERE product_id=? AND zone_id=?", (product_id, zone_id),
        ).one()
        return tuple(row) if row else (0, 0, None)

    def order(self, order_id):
        row = self.execute("SELECT status,items_json FROM orders_by_id WHERE order_id=?", (order_id,)).one()
        return {"status": row.status, "items": json.loads(row.items_json)} if row else None

    def journal(self, event_id):
        return self.execute("SELECT * FROM processed_events WHERE event_id=?", (event_id,)).one()

    def save_intent(self, event, offset, plan):
        status = "PENDING" if plan is not None else "STALE"
        self.execute(
            "INSERT INTO processed_events "
            "(event_id,status,event_type,supplier_id,kafka_offset,plan_json) VALUES (?,?,?,?,?,?) "
            "USING TIMESTAMP ?",
            (event.event_id, status, event.kind, event.supplier, offset,
             json.dumps(plan) if plan is not None else None, OFFSET_EPOCH_US + 2 * offset),
        )

    def mark_done(self, event_id, offset):
        self.execute(
            "UPDATE processed_events USING TIMESTAMP ? SET status=?, plan_json=null WHERE event_id=?",
            (OFFSET_EPOCH_US + 2 * offset + 1, "APPLIED", event_id),
        )

    def apply(self, plan, offset):
        timestamp = OFFSET_EPOCH_US + offset
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=QUORUM)

        def add(query, values):
            batch.add(self.prepare(query), (timestamp, *values))

        for product_id, zone_id, available, reserved, supplier in plan["zones"]:
            add("UPDATE inventory_by_product_zone USING TIMESTAMP ? "
                "SET available_quantity=?,reserved_quantity=?,supplier_id=? "
                "WHERE product_id=? AND zone_id=?",
                (available, reserved, supplier, product_id, zone_id))
            add("UPDATE inventory_by_product USING TIMESTAMP ? "
                "SET available_quantity=?,reserved_quantity=? WHERE product_id=? AND zone_id=?",
                (available, reserved, product_id, zone_id))
            add("UPDATE inventory_by_zone USING TIMESTAMP ? "
                "SET available_quantity=?,reserved_quantity=? WHERE zone_id=? AND product_id=?",
                (available, reserved, zone_id, product_id))
        for product_id, available, reserved, event_us in plan["products"]:
            add("UPDATE inventory_by_product USING TIMESTAMP ? "
                "SET total_available=?,total_reserved=?,last_event_us=? WHERE product_id=?",
                (available, reserved, event_us, product_id))
        order = plan["order"]
        if order:
            add("UPDATE orders_by_id USING TIMESTAMP ? SET status=?,items_json=? WHERE order_id=?",
                (order["status"], json.dumps(order["items"]), order["order_id"]))
        self.session.execute(batch, timeout=12)
