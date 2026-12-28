import json
import sys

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
    "group.id": "carga",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumidor.subscribe(["pedidos"])

escritos, vacios = 0, 0
try:
    with psycopg.connect(CONEXION, autocommit=True) as bd:
        while vacios < 5:                       # cinco segundos sin nada: ya está todo
            mensaje = consumidor.poll(1.0)
            if mensaje is None or mensaje.error():
                vacios += 1 if consumidor.assignment() else 0
                continue
            vacios = 0
            bd.execute(INSERTAR, json.loads(mensaje.value()))
            escritos += 1
            if "--caer" in sys.argv and escritos == 2750:
                raise RuntimeError("Me caigo sin confirmar los últimos 250")
            if escritos % 500 == 0:
                consumidor.commit(asynchronous=False)
        if escritos % 500:
            consumidor.commit(asynchronous=False)
finally:
    consumidor.close()
print(f"Escritos en esta ejecución: {escritos}")
