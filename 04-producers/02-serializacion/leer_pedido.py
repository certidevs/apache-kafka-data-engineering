import json
import os
from datetime import datetime
from decimal import Decimal

from confluent_kafka import Consumer, TopicPartition

consumidor = Consumer({
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    "broker.address.family": "v4",
    "group.id": "lector-python",
})
consumidor.assign([TopicPartition("pedidos", 1, 0)])
mensaje = consumidor.poll(10)
if mensaje is None or mensaje.error():
    raise SystemExit("No ha llegado ningún mensaje")

pedido = json.loads(mensaje.value())
print("cliente_id:", pedido["cliente_id"])
print("total:", repr(Decimal(pedido["total"])))
print("fecha:", datetime.fromisoformat(pedido["fecha"]).isoformat())
consumidor.close()
