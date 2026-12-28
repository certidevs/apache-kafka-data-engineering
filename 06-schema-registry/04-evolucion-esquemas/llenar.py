import json
from datetime import datetime
from decimal import Decimal
from itertools import islice
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from cambios import registro


def a_pedido(texto):
    pedido = json.loads(texto)
    pedido["fecha"] = datetime.fromisoformat(pedido["fecha"])
    pedido["total"] = Decimal(pedido["total"])
    for linea in pedido["lineas"]:
        linea["precio"] = Decimal(linea["precio"])
        linea["descuento"] = Decimal(linea["descuento"])
    return pedido


serializar = AvroSerializer(registro, Path("pedido.avsc").read_text(encoding="utf-8"))
contexto = SerializationContext("pedidos", MessageField.VALUE)
productor = Producer({"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"})
with open("datos/pedidos.txt", encoding="utf-8") as fichero:
    for linea in islice(fichero, 100):
        cliente, texto = linea.rstrip("\n").split("|", 1)
        valor = serializar(a_pedido(texto), contexto)
        productor.produce("pedidos", key=cliente, value=valor)
productor.flush()
print("100 pedidos en el topic pedidos")
