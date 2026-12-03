import json
import logging
import time
from pathlib import Path

from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from confluent_kafka import KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

from .config import CASSANDRA, DLQ, EVENTS, KAFKA, SUBJECT
from .events import avro_schema
from .wire import registry


def retry(action, seconds=240):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return action()
        except Exception as exc:
            if time.monotonic() >= deadline:
                raise
            logging.warning("Waiting for dependencies: %s", exc)
            time.sleep(3)


def migrate():
    with Cluster(CASSANDRA, connect_timeout=5) as cluster:
        session = cluster.connect()
        for path in sorted(Path("migrations").glob("*.cql")):
            for statement in path.read_text().split(";"):
                statement = statement.strip()
                if not statement:
                    continue
                if statement.startswith("ALTER TABLE "):
                    _, _, table, _, column, _ = statement.split()
                    keyspace, name = table.split(".")
                    present = session.execute(
                        SimpleStatement(
                            "SELECT column_name FROM system_schema.columns "
                            "WHERE keyspace_name=%s AND table_name=%s AND column_name=%s"
                        ), (keyspace, name, column),
                    ).one()
                    if present:
                        continue
                session.execute(statement)


def prepare_topics():
    admin = AdminClient({"bootstrap.servers": KAFKA})
    topics = [NewTopic(EVENTS, 1, 1), NewTopic(DLQ, 1, 1)]
    for future in admin.create_topics(topics, request_timeout=8).values():
        try:
            future.result()
        except Exception as exc:
            if not exc.args or not isinstance(exc.args[0], KafkaError):
                raise
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    if len(admin.list_topics(EVENTS, timeout=5).topics[EVENTS].partitions) != 1:
        raise RuntimeError(f"{EVENTS} must have exactly one partition")


def register_schemas():
    registry(f"/config/{SUBJECT}", "PUT", {"compatibility": "BACKWARD"})
    for version in (1, 2):
        result = registry(f"/subjects/{SUBJECT}/versions", "POST",
                          {"schema": json.dumps(avro_schema(version))})
        print(f"Avro V{version}: schema ID {result['id']}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    retry(migrate)
    retry(prepare_topics)
    retry(register_schemas)
