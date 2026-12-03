from confluent_kafka import Producer

from .config import KAFKA


def producer():
    return Producer({
        "bootstrap.servers": KAFKA, "enable.idempotence": True,
        "message.timeout.ms": 10000,
    })


def publish(client, topic, payload, key=None):
    results = []
    client.produce(topic, value=payload, key=key,
                   on_delivery=lambda error, message: results.append((error, message)))
    if client.flush(12) or not results:
        raise TimeoutError(f"Delivery to {topic} did not complete")
    error, message = results[0]
    if error is not None:
        raise RuntimeError(f"Delivery to {topic} failed: {error}")
    return message.offset()
