import json

from confluent_kafka import Producer

from eventos import leer_pedidos

productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
})


def entrega(error, mensaje):
    if error:
        print(f"FALLO cliente {mensaje.key().decode()}: {error}")
    else:
        print(f"Entregado: partición {mensaje.partition()}, offset {mensaje.offset()}")


for cliente, pedido in list(leer_pedidos())[:5]:
    productor.produce("pedidos", key=cliente, value=json.dumps(pedido, ensure_ascii=False),
                      on_delivery=entrega)
    productor.poll(0)

print(f"Esperando: {len(productor)} en la cola")
pendientes = productor.flush(10)
print(f"Sin entregar: {pendientes}")
