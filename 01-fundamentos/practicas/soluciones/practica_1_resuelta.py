"""Práctica 1 · Reconstruir el historial de cada cliente

Tres consumidores han guardado lo que han leído de un topic de estados de pedido y lo han
juntado en una sola lista, desordenada. Cada registro es (partición, offset, clave, estado).

1. historial(): los estados de cada clave, en el orden en que se escribieron.
2. huecos(): los offsets que faltan en cada partición entre el menor y el mayor que hay.
3. repartidas(): las claves que aparecen en más de una partición. Su orden ya no está
   garantizado (pasa, por ejemplo, al añadir particiones a un topic).

No necesitas Kafka. Ejecuta:  uv run python 01-fundamentos/practicas/soluciones/practica_1_resuelta.py
"""
import sys

LEIDOS = [
    (1, 7, "cliente-8", "enviado"),
    (0, 3, "cliente-3", "nuevo"),
    (1, 5, "cliente-8", "nuevo"),
    (2, 1, "cliente-5", "nuevo"),
    (0, 4, "cliente-3", "pagado"),
    (1, 8, "cliente-8", "entregado"),
    (2, 4, "cliente-5", "pagado"),
    (1, 6, "cliente-8", "pagado"),
    (3, 0, "cliente-3", "enviado"),
    (2, 3, "cliente-9", "nuevo"),
    (0, 6, "cliente-3", "devuelto"),
]


def historial(registros):
    """Devuelve {clave: [estados]} ordenados por partición y offset."""
    resultado = {}
    for _, _, clave, estado in sorted(registros):
        resultado.setdefault(clave, []).append(estado)
    return resultado


def huecos(registros):
    """Devuelve {partición: [offsets que faltan]}, solo para las particiones con huecos."""
    vistos = {}
    for particion, offset, _, _ in registros:
        vistos.setdefault(particion, set()).add(offset)
    faltan = {p: sorted(set(range(min(o), max(o) + 1)) - o) for p, o in vistos.items()}
    return {p: offsets for p, offsets in faltan.items() if offsets}


def repartidas(registros):
    """Devuelve el conjunto de claves que están en más de una partición."""
    particiones = {}
    for particion, _, clave, _ in registros:
        particiones.setdefault(clave, set()).add(particion)
    return {clave for clave, donde in particiones.items() if len(donde) > 1}


def comprobar():
    h = historial(LEIDOS)
    assert h["cliente-8"] == ["nuevo", "pagado", "enviado", "entregado"], (
        "cliente-8 debe salir en orden de offset, no en el orden de la lista")
    assert h["cliente-5"] == ["nuevo", "pagado"], "cliente-5 tiene dos estados, en orden de offset"
    assert set(h) == {"cliente-3", "cliente-5", "cliente-8", "cliente-9"}, "faltan o sobran claves"
    assert huecos(LEIDOS) == {0: [5], 2: [2]}, (
        "faltan el offset 5 de la partición 0 y el 2 de la 2; las demás no tienen huecos")
    assert repartidas(LEIDOS) == {"cliente-3"}, "solo cliente-3 está en dos particiones"
    assert historial([]) == {} and huecos([]) == {} and repartidas([]) == set(), (
        "con una lista vacía no hay nada que devolver")


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except AssertionError as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
