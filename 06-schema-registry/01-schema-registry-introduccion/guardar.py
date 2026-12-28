from pathlib import Path

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
esquema = Schema(Path("pedido.avsc").read_text(encoding="utf-8"), "AVRO")
guardado = registro.register_schema_full_response("pedidos-value", esquema)
print("id:", guardado.schema_id, "versión:", guardado.version)
