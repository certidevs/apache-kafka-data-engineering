"""Práctica 2 · Qué hacer con cada conector

Recibes la respuesta de GET /connectors?expand=status. Completa acciones(estado), que
devuelve (llamadas, sin_tareas):

- llamadas es una lista de (método, ruta) en orden alfabético de conector:
  - Si el conector o alguna tarea está FAILED, reinicia solo lo que ha fallado, con
    includeTasks y onlyFailed.
  - Si el conector está PAUSED, reanúdalo (si además había fallado algo, primero reinicia).
  - Un conector STOPPED está parado a propósito: no lo toques.
- sin_tareas es la lista de conectores RUNNING sin ninguna tarea: están en marcha y no
  copian nada.

No necesitas Kafka. Ejecuta:  uv run python 07-connect/practicas/soluciones/practica_2_resuelta.py
"""
import sys


def conector(estado, *tareas):
    return {"status": {"connector": {"state": estado},
                       "tasks": [{"id": n, "state": e} for n, e in enumerate(tareas)]}}


ESTADO = {
    "stock": conector("PAUSED", "PAUSED"),
    "pedidos-jdbc": conector("RUNNING", "RUNNING", "FAILED"),
    "almacen": conector("FAILED"),
    "clientes": conector("RUNNING", "RUNNING"),
    "nuevo": conector("RUNNING"),
    "antiguo": conector("STOPPED"),
    "roto": conector("PAUSED", "FAILED"),
}


def acciones(estado):
    llamadas, sin_tareas = [], []
    for nombre in sorted(estado):
        datos = estado[nombre]["status"]
        conector_ = datos["connector"]["state"]
        tareas = [t["state"] for t in datos["tasks"]]
        if conector_ == "STOPPED":
            continue
        if conector_ == "FAILED" or "FAILED" in tareas:
            llamadas.append(("POST", f"/connectors/{nombre}/restart?includeTasks=true&onlyFailed=true"))
        if conector_ == "PAUSED":
            llamadas.append(("PUT", f"/connectors/{nombre}/resume"))
        if conector_ == "RUNNING" and not tareas:
            sin_tareas.append(nombre)
    return llamadas, sin_tareas


def reinicio(nombre):
    return "POST", f"/connectors/{nombre}/restart?includeTasks=true&onlyFailed=true"


def comprobar():
    llamadas, sin_tareas = acciones(ESTADO)
    esperado = [reinicio("almacen"), reinicio("pedidos-jdbc"), reinicio("roto"),
                ("PUT", "/connectors/roto/resume"), ("PUT", "/connectors/stock/resume")]
    assert llamadas == esperado, f"llamadas: {llamadas}"
    assert sin_tareas == ["nuevo"], f"sin tareas: {sin_tareas}"
    assert acciones({}) == ([], []), "sin conectores no hay nada que hacer"
    assert acciones({"a": conector("RUNNING", "RUNNING", "RUNNING")}) == ([], []), "lo que va bien no se toca"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, KeyError, TypeError, ValueError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
