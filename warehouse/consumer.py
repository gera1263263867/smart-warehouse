import base64
import json
import logging
import time
from datetime import datetime, timezone
from urllib.request import urlopen
from wsgiref.simple_server import make_server, WSGIRequestHandler
from threading import Thread
from socketserver import ThreadingMixIn
from wsgiref.simple_server import WSGIServer

from cassandra import DriverException
from cassandra.cluster import NoHostAvailable
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

from .config import DLQ, EVENTS, GROUP, KAFKA
from .events import Event, InvalidEvent
from .kafka_io import producer, publish
from .state import make_plan
from .storage import Store
from .wire import decode

PROCESSED = Counter("events_processed_total", "Applied warehouse events", ["event_type"])
DURATION = Histogram("event_processing_duration_seconds", "Warehouse event processing time")
WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra write attempts")


class QuietHandler(WSGIRequestHandler):
    def log_message(self, fmt, *args):
        pass


class ConcurrentServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


def serve_http(store, consumer):
    kafka = AdminClient({"bootstrap.servers": KAFKA})

    def app(env, start_response):
        path = env["PATH_INFO"]
        if path == "/metrics":
            metrics = generate_latest()
            try:
                with urlopen("http://lag-exporter:8001/metrics", timeout=1) as response:
                    metrics += response.read()
            except OSError:
                pass
            start_response("200 OK", [("Content-Type", CONTENT_TYPE_LATEST)])
            return [metrics]

        if path == "/health":
            try:
                metadata = kafka.list_topics(EVENTS, timeout=2).topics[EVENTS]
                if metadata.error:
                    raise RuntimeError(metadata.error)
                if not any(partition.topic == EVENTS for partition in consumer.assignment()):
                    raise RuntimeError("Consumer has no warehouse-events partition assignment")
                store.execute("SELECT status FROM processed_events WHERE event_id=?", ("__healthcheck__",))
                status, body = "200 OK", b'{"status":"ok"}\n'
            except Exception as exc:
                logging.warning("Readiness check failed: %s", exc)
                status, body = "503 Service Unavailable", b'{"status":"unavailable"}\n'
            start_response(status, [("Content-Type", "application/json")])
            return [body]

        start_response("404 Not Found", [("Content-Type", "text/plain")])
        return [b"Not found\n"]

    server = make_server("0.0.0.0", 8000, app, server_class=ConcurrentServer,
                         handler_class=QuietHandler)
    Thread(target=server.serve_forever, daemon=True).start()


def write(action, *args):
    try:
        return action(*args)
    except (DriverException, NoHostAvailable):
        WRITE_ERRORS.inc()
        raise


def apply_event(store, event, offset):
    previous = store.journal(event.event_id)
    if previous:
        if previous.status != "PENDING":
            return "duplicate"
        if previous.kafka_offset != offset:
            raise RuntimeError("Pending journal entry belongs to a different Kafka offset")
        plan = json.loads(previous.plan_json)
    else:
        plan = make_plan(event, store)
        write(store.save_intent, event, offset, plan)
        if plan is None:
            return "stale"

    write(store.apply, plan, offset)
    write(store.mark_done, event.event_id, offset)
    return "applied"


def park_event(client, message, original, error):
    raw = message.value()
    source = f"{message.topic()}:{message.partition()}:{message.offset()}"
    envelope = {
        "original_event": original,
        "raw_payload_base64": base64.b64encode(raw).decode() if raw is not None else None,
        "error_reason": str(error),
        "error_code": error.code,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
        },
    }
    publish(client, DLQ, json.dumps(envelope).encode(), key=source)


def process(store, dlq, message):
    original = None
    try:
        original, version = decode(message.value())
        event = Event.parse(original, version)
        outcome = apply_event(store, event, message.offset())
    except InvalidEvent as exc:
        park_event(dlq, message, original, exc)
        return "dlq", (original or {}).get("event_id"), (original or {}).get("event_type")
    return outcome, event.event_id, event.kind


def process_with_retry(store, dlq, message):
    deadline = time.monotonic() + 75
    with DURATION.time():
        while True:
            try:
                return process(store, dlq, message)
            except (DriverException, NoHostAvailable, KafkaException, OSError, RuntimeError):
                if time.monotonic() >= deadline:
                    raise
                logging.exception("Temporary failure at offset %s, retrying", message.offset())
                time.sleep(2)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    store = Store().connect()
    consumer = Consumer({
        "bootstrap.servers": KAFKA, "group.id": GROUP, "enable.auto.commit": False,
        "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
    })
    dlq = producer()
    try:
        consumer.subscribe([EVENTS])
        serve_http(store, consumer)
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                logging.warning("Kafka poll: %s", message.error())
                continue
            outcome, event_id, kind = process_with_retry(store, dlq, message)
            if outcome == "applied":
                PROCESSED.labels(event_type=kind).inc()
            logging.info("event_id=%s event_type=%s partition=%s offset=%s outcome=%s",
                         event_id, kind, message.partition(), message.offset(), outcome)
            committed = consumer.commit(message=message, asynchronous=False)
            if any(partition.error for partition in committed):
                raise KafkaException(f"Offset commit failed: {committed}")
    finally:
        consumer.close()
        store.cluster.shutdown()


if __name__ == "__main__":
    main()
