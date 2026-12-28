import json
import sys

from confluent_kafka import Consumer

consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "almacen",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumidor.subscribe(["pedidos"])

caer = "--caer" in sys.argv
preparados = 0
try:
    while preparados < 4:
        mensaje = consumidor.poll(1.0)
        if mensaje is None or mensaje.error():
            continue
        pedido = json.loads(mensaje.value())
        print(f"Preparo el pedido {pedido['pedido_id']} "
              f"(partición {mensaje.partition()}, offset {mensaje.offset()})")
        preparados += 1
        if caer and preparados == 3:
            raise RuntimeError("Me caigo antes de confirmar")
        consumidor.commit(message=mensaje, asynchronous=False)
finally:
    consumidor.close()
