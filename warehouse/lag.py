import logging
import time

from confluent_kafka import Consumer, TopicPartition
from prometheus_client import CollectorRegistry, Gauge, start_http_server

from .config import EVENTS, GROUP, KAFKA


def main():
    logging.basicConfig(level=logging.INFO)
    registry = CollectorRegistry()
    lag = Gauge("consumer_lag", "Latest offset minus committed offset", ["partition"], registry=registry)
    start_http_server(8001, registry=registry)
    # Offset queries alone do not subscribe or join the consumer group.
    observer = Consumer({"bootstrap.servers": KAFKA, "group.id": GROUP, "enable.auto.commit": False})
    try:
        while True:
            try:
                metadata = observer.list_topics(EVENTS, timeout=3).topics[EVENTS]
                if metadata.error:
                    raise RuntimeError(metadata.error)
                partitions = [TopicPartition(EVENTS, index) for index in sorted(metadata.partitions)]
                for result in observer.committed(partitions, timeout=3):
                    if result.error:
                        raise RuntimeError(result.error)
                    low, high = observer.get_watermark_offsets(result, timeout=3)
                    committed = result.offset if result.offset >= low else low
                    lag.labels(str(result.partition)).set(max(0, high - committed))
            except Exception:
                logging.exception("Cannot get Kafka lag")
                lag.clear()
            time.sleep(2)
    finally:
        observer.close()


if __name__ == "__main__":
    main()
