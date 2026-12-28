"""Consumidor con reintentos, registro y topic de errores, para copiar a tu proyecto.

Cada mensaje se procesa y solo después se confirma su offset. Si procesar() falla, se reintenta
con esperas crecientes; si no hay manera (o lanza ErrorPermanente), el mensaje se copia a un
topic de errores con el motivo en las cabeceras y el consumo sigue. Si ni siquiera se puede
copiar, el programa se detiene sin confirmar, para no perderlo.

La suma de las esperas tiene que ser menor que max.poll.interval.ms.
"""
import logging
import os
import signal
import time
from collections import Counter

from confluent_kafka import Consumer, KafkaException, Producer

registro = logging.getLogger("cliente_kafka")

AJUSTES_PRODUCTOR = {"enable.idempotence": True, "acks": "all", "compression.type": "zstd"}
AJUSTES_CONSUMIDOR = {"enable.auto.commit": False, "auto.offset.reset": "earliest"}


class ErrorPermanente(Exception):
    """Lánzala desde procesar() cuando reintentar no vaya a servir de nada."""


class ErrorDeEnvio(Exception):
    """El broker no ha confirmado un mensaje."""


def crear_productor(bootstrap, **extra):
    return Producer(AJUSTES_PRODUCTOR | {"bootstrap.servers": bootstrap} | extra)


def crear_consumidor(bootstrap, grupo, **extra):
    return Consumer(AJUSTES_CONSUMIDOR | {"bootstrap.servers": bootstrap, "group.id": grupo} | extra)


def enviar_confirmado(productor, topic, clave, valor, cabeceras=None, plazo=10.0, reloj=time.monotonic):
    """Envía un mensaje y espera a que el broker lo confirme. Pensada para pocos mensajes."""
    respuestas = []
    limite = reloj() + plazo
    while True:
        try:
            productor.produce(topic, key=clave, value=valor, headers=cabeceras,
                              on_delivery=lambda error, _: respuestas.append(error))
            break
        except BufferError:
            if reloj() >= limite:
                raise ErrorDeEnvio(f"{topic}: la cola local sigue llena") from None
            productor.poll(0.1)
    productor.flush(plazo)
    if not respuestas:
        raise ErrorDeEnvio(f"{topic}: sin confirmación en {plazo} s")
    if respuestas[0] is not None:
        raise ErrorDeEnvio(f"{topic}: {respuestas[0]}")


def donde(mensaje):
    return f"{mensaje.topic()}/{mensaje.partition()}/{mensaje.offset()}"


def tratar(mensaje, procesar, productor, topic_errores, intentos=3, espera=1.0, dormir=time.sleep):
    """Devuelve "procesado" o "apartado"."""
    for intento in range(1, intentos + 1):
        try:
            procesar(mensaje)
            return "procesado"
        except ErrorPermanente as error:
            motivo = str(error)
            break
        except Exception as error:
            motivo = f"{type(error).__name__}: {error}"
            registro.warning("intento %d de %d en %s: %s", intento, intentos, donde(mensaje), motivo)
            if intento < intentos:
                dormir(espera * 2 ** (intento - 1))
    enviar_confirmado(productor, topic_errores, mensaje.key(), mensaje.value(),
                      cabeceras=[("motivo", motivo), ("origen", donde(mensaje))])
    registro.error("apartado %s: %s", donde(mensaje), motivo)
    return "apartado"


def consumir(consumidor, procesar, productor, topic_errores, seguir=lambda: True, **opciones):
    """Consume mientras seguir() sea verdadero y cierra el consumidor al salir."""
    cuenta = Counter()
    try:
        while seguir():
            mensaje = consumidor.poll(1.0)
            if mensaje is None:
                continue
            if mensaje.error():
                if mensaje.error().fatal():
                    raise KafkaException(mensaje.error())
                registro.warning("error del consumidor: %s", mensaje.error())
                continue
            cuenta[tratar(mensaje, procesar, productor, topic_errores, **opciones)] += 1
            consumidor.commit(message=mensaje, asynchronous=False)
    finally:
        consumidor.close()
    return cuenta


def procesar_ejemplo(mensaje):
    """Cambia esta función por tu trabajo."""
    if not mensaje.value():
        raise ErrorPermanente("mensaje vacío")
    registro.info("procesado %s: %s", donde(mensaje), mensaje.value()[:80])


def principal():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bootstrap = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.environ.get("TOPIC", "pedidos")
    errores = os.environ.get("TOPIC_ERRORES", f"{topic}.errores")

    activo = True

    def parar(*_):
        nonlocal activo
        activo = False

    signal.signal(signal.SIGINT, parar)
    signal.signal(signal.SIGTERM, parar)

    consumidor = crear_consumidor(bootstrap, os.environ.get("GRUPO", "plantilla"))
    consumidor.subscribe([topic])
    registro.info("leyendo %s; Ctrl+C para parar", topic)
    cuenta = consumir(consumidor, procesar_ejemplo, crear_productor(bootstrap), errores, seguir=lambda: activo)
    registro.info("procesados %d, apartados %d", cuenta["procesado"], cuenta["apartado"])


if __name__ == "__main__":
    principal()
