import json

import psycopg
from confluent_kafka import Consumer

CONEXION = "host=localhost port=5432 dbname=brujula user=brujula password=brujula"
INSERTAR = """
    INSERT INTO pedidos (pedido_id, cliente_id, fecha, canal, estado, total)
    VALUES (%(pedido_id)s, %(cliente_id)s, %(fecha)s, %(canal)s, %(estado)s, %(total)s)
    ON CONFLICT (pedido_id) DO UPDATE SET estado = EXCLUDED.estado, total = EXCLUDED.total
"""
consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "cargador",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumidor.subscribe(["pedidos"])

try:
    with psycopg.connect(CONEXION, autocommit=True) as bd:
        while True:
            mensaje = consumidor.poll(1.0)
            if mensaje is None or mensaje.error():
                continue
            pedido = json.loads(mensaje.value())
            bd.execute(INSERTAR, pedido)
            consumidor.commit(message=mensaje, asynchronous=False)
            print(f"Cargado el pedido {pedido['pedido_id']} (offset {mensaje.offset()})")
finally:
    consumidor.close()
