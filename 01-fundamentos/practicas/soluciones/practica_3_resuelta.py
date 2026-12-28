"""Práctica 3 · Si se caen brokers, ¿se puede seguir escribiendo?

Cada partición tiene sus réplicas (en orden) y su ISR, las que están al día. Al caerse
brokers, estos salen del ISR y el líder pasa a ser el primero de las réplicas que siga en el
ISR. Si no queda ninguno, la partición se queda sin líder (no se eligen líderes atrasados).

1. isr_tras(): el ISR que queda al caer unos brokers.
2. se_puede_escribir(): con acks="1" basta con que haya líder; con acks="all" el ISR debe
   tener además al menos min.insync.replicas.
3. tolerancia(): cuántos brokers cualesquiera pueden caer a la vez sin que ninguna partición
   deje de aceptar escrituras con acks="all".

No necesitas Kafka. Ejecuta:  uv run python 01-fundamentos/practicas/soluciones/practica_3_resuelta.py
"""
import sys
from itertools import combinations

PARTICIONES = [
    {"replicas": [1, 2, 3], "isr": [1, 2, 3]},
    {"replicas": [2, 3, 4], "isr": [2, 3, 4]},
    {"replicas": [4, 5, 1], "isr": [4, 1]},      # el broker 5 va atrasado
]


def isr_tras(particion, caidos):
    """Devuelve el ISR, en el orden de las réplicas, sin los brokers caídos."""
    return [b for b in particion["replicas"] if b in particion["isr"] and b not in caidos]


def se_puede_escribir(particion, caidos, min_insync, acks):
    """True si una escritura con esos acks ("1" o "all") tendría éxito."""
    vivos = isr_tras(particion, caidos)
    if acks == "all":
        return len(vivos) >= max(1, min_insync)
    return bool(vivos)


def tolerancia(particiones, min_insync):
    """Número máximo de brokers que pueden caer, sean cuales sean."""
    brokers = sorted({b for p in particiones for b in p["replicas"]})
    for cuantos in range(1, len(brokers) + 1):
        for caidos in combinations(brokers, cuantos):
            if not all(se_puede_escribir(p, set(caidos), min_insync, "all") for p in particiones):
                return cuantos - 1
    return len(brokers)


def comprobar():
    tercera = PARTICIONES[2]
    assert isr_tras(tercera, set()) == [4, 1], "el ISR va en el orden de las réplicas y sin el 5"
    assert isr_tras(tercera, {4}) == [1], "al caer el 4 queda el 1"
    assert se_puede_escribir(tercera, {4}, 2, "1"), "con acks=1 basta con tener líder"
    assert not se_puede_escribir(tercera, {4}, 2, "all"), "con un solo ISR no se llega a min.insync=2"
    assert not se_puede_escribir(tercera, {4, 1}, 1, "1"), "sin ISR no hay líder"
    assert tolerancia(PARTICIONES[:2], 2) == 1, "con tres réplicas y min.insync=2 puede caer una"
    assert tolerancia(PARTICIONES, 2) == 0, "la tercera partición ya no admite perder a un ISR"
    assert tolerancia(PARTICIONES, 1) == 1, "con min.insync=1 puede caer cualquiera, pero no dos"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except AssertionError as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
