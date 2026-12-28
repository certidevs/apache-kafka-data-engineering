from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
serializar = AvroSerializer(registro, Path("pedido.avsc").read_text(encoding="utf-8"))
contexto = SerializationContext("pedidos", MessageField.VALUE)
