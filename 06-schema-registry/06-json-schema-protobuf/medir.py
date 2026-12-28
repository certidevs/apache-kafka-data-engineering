import json

from confluent_kafka import Producer

from comun import serializar

productor = Producer({"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"})
totales = {"avro": 0, "json": 0, "proto": 0}
pedidos = 0
with open("datos/pedidos.txt", encoding="utf-8") as fichero:
    for linea in fichero:
        cliente, texto = linea.rstrip("\n").split("|", 1)
        pedido = json.loads(texto)
        pedidos += 1
        for formato in totales:
            valor = serializar(formato, pedido)
            totales[formato] += len(valor)
            productor.produce(f"pedidos-{formato}", key=cliente, value=valor)
        productor.poll(0)
productor.flush()
print(pedidos, "pedidos en cada topic")
for formato, total in totales.items():
    print(f"{formato:<6}{total // pedidos:>4} bytes por pedido")
