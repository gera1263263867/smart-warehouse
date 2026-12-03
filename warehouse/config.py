import os

KAFKA = os.getenv("KAFKA_SERVERS", "kafka:29092")
REGISTRY = os.getenv("SCHEMA_REGISTRY", "http://schema-registry:8081")
CASSANDRA = os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
EVENTS = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
SUBJECT = f"{EVENTS}-value"
