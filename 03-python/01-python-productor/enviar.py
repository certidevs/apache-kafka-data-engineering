import json
from collections import Counter

from confluent_kafka import Producer

from eventos import leer_pedidos

productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "enable.idempotence": True,
})
por_particion = Counter()
fallidos = []


def entrega(error, mensaje):
    if error:
        fallidos.append(f"{mensaje.key().decode()}: {error}")
    else:
        por_particion[mensaje.partition()] += 1


leidos = 0
for cliente, pedido in leer_pedidos():
    productor.produce("pedidos", key=cliente, value=json.dumps(pedido, ensure_ascii=False),
                      on_delivery=entrega)
    productor.poll(0)
    leidos += 1
pendientes = productor.flush(30)

entregados = sum(por_particion.values())
print(f"Leídos del CSV: {leidos}")
print(f"Entregados:     {entregados} {dict(sorted(por_particion.items()))}")
print(f"Fallidos:       {len(fallidos)}")
print(f"Sin entregar:   {pendientes}")
