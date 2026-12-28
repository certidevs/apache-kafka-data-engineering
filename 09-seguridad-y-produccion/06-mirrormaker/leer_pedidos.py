import os
import time
from pathlib import Path

from confluent_kafka import Consumer

topic = os.getenv("KAFKA_TOPIC", "pedidos")
maximo = int(os.getenv("MAX_PEDIDOS", "100000"))
salida = Path(os.getenv("SALIDA", "origen.txt"))

consumidor = Consumer({
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    "group.id": "cargador-pedidos",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "broker.address.family": "v4",
})
consumidor.subscribe([topic])

pedidos = []
inicio = ultimo = time.monotonic()
while len(pedidos) < maximo and time.monotonic() - ultimo < 10:
    mensaje = consumidor.poll(1)
    if mensaje is None:
        continue
    if mensaje.error():
        raise RuntimeError(mensaje.error())
    if not pedidos:
        print(f"Primer pedido a los {time.monotonic() - inicio:.1f} s")
    pedidos.append(mensaje.value().decode())
    ultimo = time.monotonic()

consumidor.commit(asynchronous=False)
consumidor.close()
salida.write_text("".join(f"{p}\n" for p in pedidos), encoding="utf-8")
print(f"Leídos y confirmados en {topic}: {len(pedidos)}")
