import json
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
serializar = AvroSerializer(registro, Path("pedido.avsc").read_text(encoding="utf-8"))
contexto = SerializationContext("pedidos", MessageField.VALUE)

with open("datos/pedidos.txt", encoding="utf-8") as fichero:
    cliente, texto = fichero.readline().split("|", 1)

productor = Producer({"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"})
productor.produce("pedidos", key=cliente, value=serializar(json.loads(texto), contexto))
productor.flush()
print("Enviado el pedido del cliente", cliente)
