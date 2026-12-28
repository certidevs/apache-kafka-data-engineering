import json
import time

from confluent_kafka import Producer

from eventos import leer_pedidos

productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "enable.idempotence": True,
    "message.timeout.ms": 10000,
    "reconnect.backoff.ms": 2000,
    "reconnect.backoff.max.ms": 4000,
})
inicio = time.monotonic()


def segundos():
    return f"{time.monotonic() - inicio:4.1f} s"


def entrega(error, mensaje):
    pedido = json.loads(mensaje.value())["pedido_id"]
    if error:
        print(f"{segundos()}  FALLO pedido {pedido}: {error.str()}")
    else:
        print(f"{segundos()}  entregado {pedido} en la partición {mensaje.partition()}")


for cliente, pedido in list(leer_pedidos())[:12]:
    productor.produce("pedidos", key=cliente, value=json.dumps(pedido, ensure_ascii=False),
                      on_delivery=entrega)
    print(f"{segundos()}  produce() {pedido['pedido_id']}: sin error")
    time.sleep(1)
    productor.poll(0)

pendientes = productor.flush(15)
print(f"{segundos()}  Sin entregar: {pendientes}")
