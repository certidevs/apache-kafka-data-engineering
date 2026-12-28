import os
import time
from statistics import median

from confluent_kafka import Consumer, Producer, TopicPartition

conexion = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    "broker.address.family": "v4",
}
productor = Producer(conexion)
productor.produce("pedidos", key="24", value="pedido nuevo", partition=0)
productor.flush()

consumidor = Consumer({**conexion, "group.id": "medida", "enable.auto.commit": False,
                       "fetch.wait.max.ms": 10})
_, final = consumidor.get_watermark_offsets(TopicPartition("pedidos", 0))


def leer(offset):
    inicio = time.perf_counter()
    consumidor.assign([TopicPartition("pedidos", 0, offset)])
    mensaje = None
    while mensaje is None or mensaje.error():
        mensaje = consumidor.poll(1)
    ms = (time.perf_counter() - inicio) * 1000
    consumidor.unassign()
    return ms


local = median(leer(final - 1) for _ in range(5))
primera = leer(0)
remoto = median(leer(0) for _ in range(5))
consumidor.close()

print(f"local, mediana de 5   offset {final - 1:5}  {local:7.1f} ms")
print(f"remoto, primera vez   offset     0  {primera:7.1f} ms")
print(f"remoto, mediana de 5  offset     0  {remoto:7.1f} ms")
