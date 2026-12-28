import os
import signal
import time
from pathlib import Path

from confluent_kafka import Producer

parar = False


def detener(*_):
    global parar
    parar = True


signal.signal(signal.SIGINT, detener)
signal.signal(signal.SIGTERM, detener)

confirmados = fallidos = enviados = 0


def apunta(error, mensaje):
    global confirmados, fallidos
    if error:
        fallidos += 1
    else:
        confirmados += 1


servidores = "localhost:9092,localhost:19092,localhost:19093"
productor = Producer({
    "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", servidores),
    "broker.address.family": "v4",
    "enable.idempotence": True,
})
pedidos = Path("datos/pedidos.txt").read_text(encoding="utf-8").splitlines()
while not parar:
    cliente, pedido = pedidos[enviados % len(pedidos)].split("|", 1)
    productor.produce("pedidos", key=cliente, value=pedido,
                      headers={"n": str(enviados)}, on_delivery=apunta)
    productor.poll(0)
    enviados += 1
    if enviados % 500 == 0:
        print(f"enviados {enviados}  confirmados {confirmados}  fallidos {fallidos}",
              flush=True)
    time.sleep(0.02)
productor.flush(60)
print(f"FIN  enviados {enviados}  confirmados {confirmados}  fallidos {fallidos}",
      flush=True)
