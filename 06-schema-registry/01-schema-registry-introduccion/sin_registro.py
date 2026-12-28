import time
from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

ESQUEMA = Path("pedido.avsc").read_text(encoding="utf-8")
CONTEXTO = SerializationContext("pedidos", MessageField.VALUE)
PEDIDO = {"pedido_id": 50001, "cliente_id": 24, "canal": "Tienda", "total": "60.00"}


def nuevo_programa():
    registro = SchemaRegistryClient({"url": "http://localhost:8081"})
    return registro, AvroSerializer(registro, ESQUEMA)


registro, serializar = nuevo_programa()
print("Con el registro en marcha:", len(serializar(PEDIDO, CONTEXTO)), "bytes")
print("Ahora, en otra terminal: docker compose stop schema-registry")
try:
    while registro.get_subjects():
        time.sleep(1)
except Exception:
    print("El registro ya no responde")

print("El mismo programa sigue:", len(serializar(PEDIDO, CONTEXTO)), "bytes")
try:
    nuevo_programa()[1](PEDIDO, CONTEXTO)
except Exception as error:
    print("Uno recién arrancado:", type(error).__name__, error)
