import json
from decimal import ROUND_HALF_UP, Decimal

from confluent_kafka import Consumer, Producer

SERVIDOR = {"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"}
consumidor = Consumer(SERVIDOR | {"group.id": "devolucion", "auto.offset.reset": "earliest",
                                  "enable.auto.commit": False})
productor = Producer(SERVIDOR)
consumidor.subscribe(["pedidos.dlq"])

vacios = 0
while vacios < 5:
    mensaje = consumidor.poll(1.0)
    if mensaje is None or mensaje.error():
        vacios += 1 if consumidor.assignment() else 0
        continue
    if dict(mensaje.headers())["motivo"].decode() == "el total no es un número":
        pedido = json.loads(mensaje.value())
        total = sum(Decimal(x["precio"]) * x["unidades"] * (1 - Decimal(x["descuento"]))
                    for x in pedido["lineas"])
        pedido["total"] = str(total.quantize(Decimal("0.01"), ROUND_HALF_UP))
        productor.produce("pedidos", key=mensaje.key(),
                          value=json.dumps(pedido, ensure_ascii=False))
        productor.flush(10)
        print(f"Devuelto el pedido {pedido['pedido_id']} con total {pedido['total']}")
        break
consumidor.close()
