"""Práctica 3 · Cuántas peticiones salen de tu productor

El productor junta los registros de una partición en un lote. El lote sale cuando no cabe el
siguiente registro (batch_size, en bytes) o cuando su primer registro lleva linger_ms esperando.

Completa lotes(). Cada registro es (instante en ms, bytes) y vienen ordenados por instante.
Devuelve la lista de lotes como (instante de salida, registros), con estas reglas:

- Antes de añadir un registro, sale el lote abierto si su plazo ya se ha cumplido
  (instante del registro >= primer instante + linger_ms), con ese plazo como instante de salida.
- Si el registro no cabe, el lote sale en el instante del registro.
- Un registro mayor que batch_size va solo en su propio lote, y ese lote sale en el acto.
- Con linger_ms = 0, cada registro sale en el instante en que llega.
- El último lote sale al cumplirse su plazo.

Es un modelo simplificado: no cuenta las cabeceras ni la compresión.
Ejecuta:  uv run python 04-producers/practicas/soluciones/practica_3_resuelta.py
"""
import sys


def lotes(registros, batch_size, linger_ms):
    salidas, abierto, ocupado, plazo = [], [], 0, None
    for instante, tamano in registros:
        if abierto and instante >= plazo:
            salidas.append((plazo, abierto))
            abierto, ocupado = [], 0
        if abierto and ocupado + tamano > batch_size:
            salidas.append((instante, abierto))
            abierto, ocupado = [], 0
        if not abierto:
            plazo = instante + linger_ms
        abierto.append((instante, tamano))
        ocupado += tamano
        if tamano > batch_size or linger_ms == 0:
            salidas.append((instante, abierto))
            abierto, ocupado = [], 0
    if abierto:
        salidas.append((plazo, abierto))
    return salidas


def resumen(registros, batch_size, linger_ms):
    resultado = lotes(registros, batch_size, linger_ms)
    assert resultado is not None, "devuelve la lista de lotes"
    return [(salida, [t for t, _ in lote]) for salida, lote in resultado]


def comprobar():
    pedidos = [(0, 400), (2, 400), (4, 400), (20, 400), (40, 1500), (41, 100)]
    assert resumen(pedidos, batch_size=1000, linger_ms=10) == [
        (4, [0, 2]), (14, [4]), (30, [20]), (40, [40]), (51, [41])], "con 1.000 bytes y 10 ms"
    assert [s for s, _ in resumen(pedidos, batch_size=16384, linger_ms=10)] == [10, 30, 50], (
        "con lotes grandes solo manda el plazo")
    assert len(resumen(pedidos, batch_size=16384, linger_ms=0)) == 6, "sin espera, una petición por registro"
    assert resumen([(0, 100), (10, 100)], batch_size=1000, linger_ms=10) == [(10, [0]), (20, [10])], (
        "un registro que llega justo al cumplirse el plazo ya no entra en el lote")
    assert resumen([(0, 500), (1, 500)], batch_size=1000, linger_ms=5) == [(5, [0, 1])], "1.000 bytes caben justos"
    assert resumen([], batch_size=1000, linger_ms=5) == [], "sin registros no hay lotes"
    todos = [t for _, lote in resumen(pedidos, 1000, 10) for t in lote]
    assert todos == [t for t, _ in pedidos], "no se pierde ni se repite ningún registro"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, TypeError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
