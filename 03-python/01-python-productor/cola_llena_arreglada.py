import json

from confluent_kafka import Producer

from eventos import leer_pedidos

productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "queue.buffering.max.messages": 1000,
})

enviados = 0
for cliente, pedido in leer_pedidos():
    mensaje = json.dumps(pedido, ensure_ascii=False)
    while True:
        try:
            productor.produce("pedidos", key=cliente, value=mensaje)
            break
        except BufferError:
            productor.poll(0.1)
    enviados += 1
productor.flush()
print(f"Enviados: {enviados}")
