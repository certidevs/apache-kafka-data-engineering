import json

from confluent_kafka import Producer

from eventos import leer_pedidos

productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "linger.ms": 1000,
})

pedidos = list(leer_pedidos())[:5]
for cliente, pedido in pedidos:
    productor.produce("pedidos", key=cliente, value=json.dumps(pedido, ensure_ascii=False))

print(f"Enviados {len(pedidos)} pedidos")
