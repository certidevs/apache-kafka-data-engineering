"""Práctica 3 · Saltar un mensaje que rompe el sink

Un conector sink se atasca en un mensaje roto. Para saltarlo con la API REST hay que parar el
conector, cambiar el offset de esa partición y reanudarlo.

Completa saltar(nombre, offsets, topic, particion, offset_roto). offsets es la respuesta de
GET /connectors/<nombre>/offsets. Devuelve la lista de llamadas (método, ruta, cuerpo), con
cuerpo None cuando no hace falta:

- En el PATCH va solo la partición afectada, con el offset del siguiente mensaje.
- Si el offset confirmado ya está más allá del roto, no hay nada que saltar: lanza ValueError.
- Una partición que todavía no aparece en offsets no ha confirmado nada: se salta igual.

No necesitas Kafka. Ejecuta:  uv run python 07-connect/practicas/soluciones/practica_3_resuelta.py
"""
import sys


def offset_de(topic, particion, offset):
    return {"partition": {"kafka_topic": topic, "kafka_partition": particion},
            "offset": {"kafka_offset": offset}}


OFFSETS = {"offsets": [offset_de("pedidos", 0, 40), offset_de("pedidos", 1, 12), offset_de("stock", 0, 7)]}


def saltar(nombre, offsets, topic, particion, offset_roto):
    partition = {"kafka_topic": topic, "kafka_partition": particion}
    actual = next((e["offset"]["kafka_offset"] for e in offsets["offsets"] if e["partition"] == partition), None)
    if actual is not None and actual > offset_roto:
        raise ValueError(f"el conector ya va por el {actual}, más allá del {offset_roto}")
    base = f"/connectors/{nombre}"
    cuerpo = {"offsets": [{"partition": partition, "offset": {"kafka_offset": offset_roto + 1}}]}
    return [("PUT", f"{base}/stop", None), ("PATCH", f"{base}/offsets", cuerpo), ("PUT", f"{base}/resume", None)]


def llamadas(nombre, topic, particion, nuevo):
    base = f"/connectors/{nombre}"
    return [("PUT", f"{base}/stop", None),
            ("PATCH", f"{base}/offsets", {"offsets": [offset_de(topic, particion, nuevo)]}),
            ("PUT", f"{base}/resume", None)]


def comprobar():
    assert saltar("destino", OFFSETS, "pedidos", 1, 12) == llamadas("destino", "pedidos", 1, 13), (
        "parar, avanzar la partición 1 de pedidos al 13 y reanudar")
    assert saltar("destino", OFFSETS, "stock", 0, 9) == llamadas("destino", "stock", 0, 10), (
        "vale aunque lo roto esté más adelante que el último confirmado")
    assert saltar("otro", OFFSETS, "pedidos", 2, 0) == llamadas("otro", "pedidos", 2, 1), (
        "una partición sin offsets confirmados")
    try:
        saltar("destino", OFFSETS, "pedidos", 0, 20)
    except ValueError:
        pass
    else:
        raise AssertionError("el 20 ya está confirmado: hay que lanzar ValueError")


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, KeyError, TypeError, ValueError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
