import json
import time
from collections import Counter
from decimal import Decimal, InvalidOperation

import psycopg
from confluent_kafka import Consumer, Producer

CONEXION = "host=localhost port=5432 dbname=brujula user=brujula password=brujula"
INSERTAR = """
    INSERT INTO pedidos (pedido_id, cliente_id, fecha, canal, estado, total)
    VALUES (%(pedido_id)s, %(cliente_id)s, %(fecha)s, %(canal)s, %(estado)s, %(total)s)
    ON CONFLICT (pedido_id) DO UPDATE SET estado = EXCLUDED.estado, total = EXCLUDED.total
"""
CAMPOS = ("pedido_id", "cliente_id", "fecha", "canal", "estado", "total")
MAX_INTENTOS = 5

consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "cargador",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "enable.idempotence": True,
})
bd = None


def validar(valor):
    if not valor:
        raise ValueError("valor vacío")
    try:
        pedido = json.loads(valor)
    except ValueError:
        pedido = None
    if not isinstance(pedido, dict):
        raise ValueError("JSON no válido")
    for campo in CAMPOS:
        if campo not in pedido:
            raise ValueError(f"falta el campo {campo}")
    try:
        total = Decimal(str(pedido["total"]))
    except InvalidOperation:
        total = Decimal("NaN")
    if not total.is_finite():
        raise ValueError("el total no es un número")
    if total < 0:
        raise ValueError("el total es negativo")
    return pedido


def apartar(mensaje, motivo):
    origen = f"{mensaje.topic()}/{mensaje.partition()}/{mensaje.offset()}"
    errores = []
    productor.produce("pedidos.dlq", key=mensaje.key(), value=mensaje.value(),
                      headers={"motivo": motivo, "origen": origen},
                      on_delivery=lambda error, _: errores.append(error))
    productor.flush(10)
    if errores != [None]:
        raise RuntimeError(f"No se ha podido apartar {origen}")
    print(f"Apartado {origen}: {motivo}")
    return "apartados"


def guardar(pedido):
    global bd
    try:
        if bd is None:
            bd = psycopg.connect(CONEXION, autocommit=True, connect_timeout=5)
        bd.execute(INSERTAR, pedido)
    except psycopg.OperationalError:
        bd = None                              # la próxima vez se conecta de nuevo
        raise


def procesar(mensaje):
    try:
        pedido = validar(mensaje.value())
    except ValueError as error:
        return apartar(mensaje, str(error))
    for intento in range(1, MAX_INTENTOS + 1):
        try:
            guardar(pedido)
            print(f"Cargado el pedido {pedido['pedido_id']}")
            return "cargados"
        except psycopg.OperationalError:
            if intento < MAX_INTENTOS:
                print(f"La base de datos no responde: espero {2 ** intento} s")
                time.sleep(2 ** intento)
        except (psycopg.DataError, psycopg.IntegrityError):
            return apartar(mensaje, "la base de datos lo rechaza")
    return apartar(mensaje, "reintentos agotados")


consumidor.subscribe(["pedidos"])
cuenta, vacios = Counter(), 0
try:
    while vacios < 5:
        mensaje = consumidor.poll(1.0)
        if mensaje is None or mensaje.error():
            vacios += 1 if consumidor.assignment() else 0
            continue
        vacios = 0
        cuenta[procesar(mensaje)] += 1
        consumidor.commit(message=mensaje, asynchronous=False)
finally:
    consumidor.close()
print(f"Cargados: {cuenta['cargados']}, apartados: {cuenta['apartados']}")
