"""Práctica 2 · Cuándo salta de verdad una alerta

Una regla de Prometheus con `expr: retraso > umbral` y `for: duracion` no avisa en cuanto se
pasa el umbral. Completa estados(), que recibe las muestras (segundo, valor) de cada
evaluación y devuelve el estado tras cada una:

- "inactive" si el valor no supera el umbral.
- "pending" si lo supera, pero desde hace menos de `duracion` segundos.
- "firing" si lleva superándolo `duracion` segundos o más, sin interrupciones.

No necesitas Kafka ni Prometheus.
Ejecuta:  uv run python 09-seguridad-y-produccion/practicas/soluciones/practica_2_resuelta.py
"""
import sys


def estados(muestras, umbral, duracion):
    resultado, desde = [], None
    for segundo, valor in muestras:
        if valor <= umbral:
            desde = None
            resultado.append("inactive")
            continue
        if desde is None:
            desde = segundo
        resultado.append("firing" if segundo - desde >= duracion else "pending")
    return resultado


def comprobar():
    retrasos = [0, 40, 60, 90, 120, 80, 40, 70, 75, 95, 130, 130, 130, 20]
    muestras = [(n * 10, v) for n, v in enumerate(retrasos)]
    obtenido = estados(muestras, umbral=50, duracion=30)
    esperado = ["inactive", "inactive", "pending", "pending", "pending", "firing", "inactive",
                "pending", "pending", "pending", "firing", "firing", "firing", "inactive"]
    assert obtenido == esperado, f"sale {obtenido}"
    assert estados([(0, 50)], umbral=50, duracion=0) == ["inactive"], "igualar el umbral no es superarlo"
    assert estados([(0, 51)], umbral=50, duracion=0) == ["firing"], "con for 0s salta en la primera"
    assert estados([(0, 60), (100, 60)], umbral=50, duracion=60) == ["pending", "firing"], (
        "cuenta los segundos, no las muestras")
    assert estados([], umbral=1, duracion=1) == [], "sin muestras, sin estados"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except (AssertionError, TypeError) as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
