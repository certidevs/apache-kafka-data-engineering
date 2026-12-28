import json
from datetime import datetime
from decimal import Decimal

from confluent_kafka import Producer

from comun import contexto, serializar


def a_pedido(texto):
    pedido = json.loads(texto)
    pedido["fecha"] = datetime.fromisoformat(pedido["fecha"])
    pedido["total"] = Decimal(pedido["total"])
    for linea in pedido["lineas"]:
        linea["precio"] = Decimal(linea["precio"])
        linea["descuento"] = Decimal(linea["descuento"])
    return pedido


productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "enable.idempotence": True,
})
enviados = bytes_json = bytes_avro = 0
with open("datos/pedidos.txt", encoding="utf-8") as fichero:
    for linea in fichero:
        cliente, texto = linea.rstrip("\n").split("|", 1)
        valor = serializar(a_pedido(texto), contexto)
        productor.produce("pedidos", key=cliente, value=valor)
        productor.poll(0)
        enviados += 1
        bytes_json += len(json.dumps(json.loads(texto), separators=(",", ":")))
        bytes_avro += len(valor)

productor.flush()
print(f"{enviados} pedidos enviados")
print(f"En JSON compacto: {bytes_json // enviados} bytes por pedido")
print(f"En Avro:          {bytes_avro // enviados} bytes por pedido")
