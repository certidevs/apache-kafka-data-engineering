"""Práctica 3 · ¿Puedo parar este broker?

Antes de un mantenimiento hay que mirar dos cosas en cada partición. Completa revisar(),
que devuelve dos listas ordenadas de "topic-partición":

- atrasadas: particiones con menos réplicas sincronizadas (isr) que réplicas.
- bloquean: particiones que, al parar ese broker, se quedarían por debajo de
  min.insync.replicas y rechazarían las escrituras con acks=all.

Y una tercera cosa, seguro, que es True solo si las dos listas están vacías.

No necesitas Kafka. Ejecuta:  uv run python 09-seguridad-y-produccion/practicas/soluciones/practica_3_resuelta.py
"""
import sys


def particion(topic, numero, replicas, isr, min_insync=2):
    return {"topic": topic, "particion": numero, "replicas": replicas, "isr": isr, "min_insync": min_insync}


CLUSTER = [
    particion("pedidos", 0, [1, 2, 3], [1, 2, 3]),
    particion("pedidos", 1, [2, 3, 4], [2, 4]),
    particion("pagos", 0, [3, 4, 1], [3, 4, 1]),
    particion("pagos", 10, [4, 1, 2], [4, 1, 2], min_insync=3),
    particion("registro", 0, [2], [2], min_insync=1),
]


def revisar(particiones, broker):
    atrasadas, bloquean = [], []
    for p in particiones:
        nombre = f"{p['topic']}-{p['particion']}"
        if len(p["isr"]) < len(p["replicas"]):
            atrasadas.append(nombre)
        if broker in p["isr"] and len(p["isr"]) - 1 < p["min_insync"]:
            bloquean.append(nombre)
    return {"atrasadas": sorted(atrasadas), "bloquean": sorted(bloquean), "seguro": not atrasadas and not bloquean}


def comprobar():
    tres = revisar(CLUSTER, 3)
    assert tres == {"atrasadas": ["pedidos-1"], "bloquean": [], "seguro": False}, f"broker 3: {tres}"
    cuatro = revisar(CLUSTER, 4)
    assert cuatro["bloquean"] == ["pagos-10", "pedidos-1"], f"broker 4: {cuatro}"
    assert revisar(CLUSTER, 2)["bloquean"] == ["pagos-10", "pedidos-1", "registro-0"], (
        "con una sola réplica, parar su broker corta las escrituras")
    sanas = [CLUSTER[0], CLUSTER[2]]
    assert revisar(sanas, 1) == {"atrasadas": [], "bloquean": [], "seguro": True}, "con todo al día, se puede"
    assert revisar(sanas, 9)["seguro"] is True, "un broker sin particiones se para sin problema"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, KeyError, TypeError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
