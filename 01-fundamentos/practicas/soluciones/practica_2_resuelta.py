"""Práctica 2 · Cuánto le falta a cada grupo

Para cada partición de un topic conoces:
- inicio: el primer offset que todavía se conserva (la retención borra los antiguos),
- fin: el offset que ocupará el próximo mensaje,
- confirmado: hasta dónde ha confirmado el grupo (puede no haber confirmado nunca).

1. retraso(): mensajes pendientes en cada partición. Un grupo que no ha confirmado nada en
   una partición, o cuyo offset confirmado ya se ha borrado, leerá desde el inicio.
2. atrasados(): de varios grupos, los que superan un máximo de mensajes pendientes en total,
   del más atrasado al menos.

No necesitas Kafka. Ejecuta:  uv run python 01-fundamentos/practicas/soluciones/practica_2_resuelta.py
"""
import sys

INICIO = {0: 100, 1: 0, 2: 40}
FIN = {0: 250, 1: 80, 2: 40}
GRUPOS = {
    "almacen": {0: 250, 1: 75, 2: 40},
    "facturacion": {0: 60, 1: 80},       # el offset 60 ya se ha borrado; la 2 sin confirmar
    "correo": {0: 200},
}


def retraso(inicio, fin, confirmado):
    """Devuelve {partición: mensajes pendientes}."""
    pendientes = {}
    for particion, final in fin.items():
        desde = confirmado.get(particion)
        if desde is None or desde < inicio[particion]:
            desde = inicio[particion]
        pendientes[particion] = final - desde
    return pendientes


def atrasados(inicio, fin, grupos, maximo):
    """Devuelve [(grupo, total)] de los que tienen más de `maximo` pendientes."""
    totales = [(nombre, sum(retraso(inicio, fin, c).values())) for nombre, c in grupos.items()]
    return sorted((t for t in totales if t[1] > maximo), key=lambda t: -t[1])


def comprobar():
    assert retraso(INICIO, FIN, GRUPOS["almacen"]) == {0: 0, 1: 5, 2: 0}, (
        "almacen solo va atrasado en la partición 1")
    assert retraso(INICIO, FIN, GRUPOS["facturacion"]) == {0: 150, 1: 0, 2: 0}, (
        "si el offset confirmado ya no existe, se cuenta desde el inicio; "
        "en la 2 no queda ningún mensaje")
    assert retraso(INICIO, FIN, GRUPOS["correo"]) == {0: 50, 1: 80, 2: 0}, (
        "sin offset confirmado se cuenta todo lo que queda")
    assert atrasados(INICIO, FIN, GRUPOS, 10) == [("facturacion", 150), ("correo", 130)], (
        "facturacion (150) y correo (130) superan 10, por ese orden")
    assert atrasados(INICIO, FIN, GRUPOS, 130) == [("facturacion", 150)], (
        "con un máximo de 130, correo ya no supera el límite")


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except AssertionError as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
