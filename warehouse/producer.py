import argparse
import json
import sys
import uuid
from datetime import datetime, timezone

from .config import EVENTS
from .kafka_io import producer, publish
from .wire import encode


def send(client, fields, version=1):
    event = {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **fields,
    }
    offset = publish(client, EVENTS, encode(event, version), key=event["event_id"])
    return event, offset


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish warehouse Avro events to Kafka")
    parser.add_argument("--version", type=int, choices=(1, 2), default=1)
    parser.add_argument("event", nargs="?", help="JSON object, or omit to read standard input")
    args = parser.parse_args()
    payload = json.loads(args.event if args.event is not None else sys.stdin.read())
    event, offset = send(producer(), payload, args.version)
    print(json.dumps({"offset": offset, "event": event}, ensure_ascii=False))
