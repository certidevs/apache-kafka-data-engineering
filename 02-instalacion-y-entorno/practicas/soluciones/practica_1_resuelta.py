"""Práctica 1 · ¿A qué dirección acaba llamando el cliente?

Un cliente se conecta en dos pasos: llama a la dirección de arranque (bootstrap) y el broker le
contesta con la dirección anunciada del listener por el que ha entrado. Después el cliente
usa esa dirección anunciada. Las reglas del laboratorio son estas:

- Desde tu equipo solo existe "localhost:P" y solo si P está publicado; lleva al puerto del
  contenedor que indique `publicados`.
- Desde otro contenedor solo sirve "kafka:P", con P el puerto de un listener. Allí
  "localhost" es el propio contenedor, no el broker.

Completa conectar(), que devuelve (True, dirección anunciada) si el cliente puede usarla, o
(False, motivo) si falla en cualquiera de los dos pasos.

No necesitas Kafka. Ejecuta:  uv run python 02-instalacion-y-entorno/practicas/soluciones/practica_1_resuelta.py
"""
import sys

ESCUCHAS = {"EQUIPO": 9092, "CONTENEDORES": 29092}          # listener -> puerto
ANUNCIADAS = {"EQUIPO": "localhost:9092", "CONTENEDORES": "kafka:29092"}
PUBLICADOS = {9092: 9092}                                    # puerto de tu equipo -> contenedor


def llega(direccion, desde, escuchas, publicados):
    """Devuelve el listener al que llega una dirección, o None si no llega a ninguno."""
    maquina, puerto = direccion.rsplit(":", 1)
    puerto = int(puerto)
    if desde == "equipo":
        if maquina != "localhost" or puerto not in publicados:
            return None
        puerto = publicados[puerto]
    elif maquina != "kafka":
        return None
    return next((nombre for nombre, p in escuchas.items() if p == puerto), None)


def conectar(bootstrap, desde, escuchas=ESCUCHAS, anunciadas=ANUNCIADAS, publicados=PUBLICADOS):
    """desde es "equipo" o "contenedor". Devuelve (conecta, dirección o motivo)."""
    listener = llega(bootstrap, desde, escuchas, publicados)
    if listener is None:
        return False, f"desde {desde} no se llega a {bootstrap}"
    anunciada = anunciadas[listener]
    if llega(anunciada, desde, escuchas, publicados) is None:
        return False, f"el broker contesta {anunciada} y desde {desde} no se llega"
    return True, anunciada


def comprobar():
    assert conectar("localhost:9092", "equipo") == (True, "localhost:9092"), (
        "desde tu equipo, localhost:9092 entra por EQUIPO y le contestan localhost:9092")
    assert conectar("kafka:29092", "contenedor") == (True, "kafka:29092"), (
        "desde otro contenedor, kafka:29092 es el camino bueno")
    assert conectar("kafka:29092", "equipo")[0] is False, "tu equipo no sabe quién es kafka"
    assert conectar("localhost:9092", "contenedor")[0] is False, (
        "en un contenedor, localhost es él mismo")
    assert conectar("kafka:9092", "contenedor")[0] is False, (
        "por el 9092 entras a EQUIPO y te contestan localhost:9092, que en un contenedor falla")
    mal = dict(ANUNCIADAS, CONTENEDORES="localhost:29092")
    assert conectar("kafka:29092", "contenedor", anunciadas=mal)[0] is False, (
        "con una dirección anunciada errónea, el primer paso va bien y el segundo no")
    assert conectar("localhost:9092", "equipo", anunciadas=mal) == (True, "localhost:9092"), (
        "ese cambio no afecta a quien entra desde tu equipo")
    publicados = {19092: 9092}
    ok, direccion = conectar("localhost:19092", "equipo", publicados=publicados)
    assert not ok, "publicar en otro puerto no basta: el broker sigue anunciando localhost:9092"
    nuevas = dict(ANUNCIADAS, EQUIPO="localhost:19092")
    assert conectar("localhost:19092", "equipo", anunciadas=nuevas, publicados=publicados) == (
        True, "localhost:19092"), "anunciando el puerto publicado, vuelve a funcionar"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except AssertionError as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
