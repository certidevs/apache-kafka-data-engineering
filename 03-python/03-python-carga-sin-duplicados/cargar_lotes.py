import json
import sys
import time

import psycopg
from confluent_kafka import Consumer

CONEXION = "host=localhost port=5432 dbname=brujula user=brujula password=brujula"
INSERTAR = """
    INSERT INTO pedidos (pedido_id, cliente_id, fecha, canal, estado, total)
    VALUES (%(pedido_id)s, %(cliente_id)s, %(fecha)s, %(canal)s, %(estado)s, %(total)s)
    ON CONFLICT (pedido_id) DO UPDATE SET estado = EXCLUDED.estado, total = EXCLUDED.total
"""
TAMANO = next((int(a) for a in sys.argv[1:] if a.isdigit()), 500)

consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": f"carga-{TAMANO}",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumidor.subscribe(["pedidos"])


def escribir(bd, filas):
    with bd.cursor() as cursor:
        cursor.executemany(INSERTAR, filas)
    bd.commit()


def confirmar(bd, filas):
    consumidor.commit(asynchronous=False)


pasos = [escribir, confirmar]
if "--al-reves" in sys.argv:
    pasos.reverse()
tardanza = {"escribir": 0.0, "confirmar": 0.0}


def medir(paso, bd, filas):
    antes = time.monotonic()
    paso(bd, filas)
    tardanza[paso.__name__] += time.monotonic() - antes


lotes, total, vacios = 0, 0, 0
try:
    with psycopg.connect(CONEXION) as bd:
        while vacios < 3:
            mensajes = consumidor.consume(TAMANO, timeout=2.0)
            filas = [json.loads(m.value()) for m in mensajes if not m.error()]
            if not filas:
                vacios += 1 if consumidor.assignment() else 0
                continue
            vacios, lotes = 0, lotes + 1
            medir(pasos[0], bd, filas)
            if "--caer" in sys.argv and lotes == 3:
                raise RuntimeError(f"Me caigo entre los dos pasos, con un lote de {len(filas)}")
            medir(pasos[1], bd, filas)
            total += len(filas)
finally:
    consumidor.close()
if total:
    print(f"{total} pedidos en {lotes} lotes de {TAMANO}: "
          f"escribir {tardanza['escribir']:.2f} s, confirmar {tardanza['confirmar']:.2f} s")
