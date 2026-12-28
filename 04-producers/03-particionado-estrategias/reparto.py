import os
from collections import Counter

from confluent_kafka import Producer


def repartir(particionador):
    productor = Producer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "broker.address.family": "v4",
            "partitioner": particionador,
        }
    )
    pedidos = Counter()
    del_cliente_24 = set()

    def anota(error, mensaje):
        if error:
            print("Error:", error)
            return
        pedidos[mensaje.partition()] += 1
        if mensaje.key() == b"24":
            del_cliente_24.add(mensaje.partition())

    with open("datos/pedidos.txt", encoding="utf-8") as fichero:
        for linea in fichero:
            cliente, pedido = linea.rstrip("\n").split("|", 1)
            productor.produce("pedidos", key=cliente, value=pedido, on_delivery=anota)
            productor.poll(0)
    productor.flush()
    print(f"{particionador}: {dict(sorted(pedidos.items()))}, cliente 24 en {sorted(del_cliente_24)}")


repartir("consistent_random")
repartir("murmur2_random")
