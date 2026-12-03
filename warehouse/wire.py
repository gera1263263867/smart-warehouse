import io
import json
import struct
from functools import lru_cache
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from fastavro import parse_schema, schemaless_reader, schemaless_writer

from .config import REGISTRY, SUBJECT
from .events import InvalidEvent


def registry(path, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    with urlopen(Request(REGISTRY + path, data=data, method=method, headers=headers),
                 timeout=5) as response:
        return json.load(response)


@lru_cache(maxsize=32)
def registered_schema(version):
    result = registry(f"/subjects/{SUBJECT}/versions/{version}")
    return result["id"], parse_schema(json.loads(result["schema"]))


@lru_cache(maxsize=128)
def writer_schema(schema_id):
    try:
        result = registry(f"/schemas/ids/{schema_id}")
    except HTTPError as exc:
        if exc.code == 404:
            raise InvalidEvent(f"Unknown Avro schema ID {schema_id}", "SCHEMA_ERROR") from exc
        raise
    schema = json.loads(result["schema"])
    if schema.get("name") != "WarehouseEvent" or schema.get("namespace") != "edu.warehouse":
        raise InvalidEvent("Expected the WarehouseEvent Avro record", "SCHEMA_ERROR")
    version = 2 if any(field["name"] == "supplier_id" for field in schema["fields"]) else 1
    return parse_schema(schema), version


def encode(fields, version):
    schema_id, schema = registered_schema(version)
    buffer = io.BytesIO()
    buffer.write(struct.pack(">BI", 0, schema_id))
    schemaless_writer(buffer, schema, fields, strict_allow_default=True)
    return buffer.getvalue()


def decode(payload):
    if not payload or len(payload) < 5 or payload[0] != 0:
        raise InvalidEvent("Expected Schema Registry Avro framing", "DECODE_ERROR")
    schema_id = struct.unpack_from(">I", payload, 1)[0]
    schema, version = writer_schema(schema_id)
    try:
        buffer = io.BytesIO(payload[5:])
        fields = schemaless_reader(buffer, schema)
        if buffer.read(1):
            raise ValueError("unexpected trailing bytes")
    except (ValueError, EOFError, IndexError, UnicodeError, OverflowError) as exc:
        raise InvalidEvent(f"Invalid Avro payload: {exc}", "DECODE_ERROR") from exc
    return fields, version
