"""Práctica 3 · Leer la salida de kafka-consumer-groups.sh

SALIDA es lo que escribe `kafka-consumer-groups.sh --describe` para dos grupos. Cuando un
grupo no tiene miembros conectados, la columna CONSUMER-ID es un guion.

1. filas(): una tupla (grupo, partición, offset confirmado, retraso, consumidor) por cada
   línea de datos, con los números como int y el consumidor como None si es un guion.
2. resumen(): {grupo: {"retraso": total, "sin_leer": [particiones sin consumidor]}}.

No necesitas Kafka. Ejecuta:  uv run python 02-instalacion-y-entorno/practicas/soluciones/practica_3_resuelta.py
"""
import sys

SALIDA = """Consumer group 'almacen' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
almacen         pedidos         0          1               407             406             -               -               -
almacen         pedidos         1          3               290             287             -               -               -
almacen         pedidos         2          1               308             307             -               -               -

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                           HOST            CLIENT-ID
analitica       pedidos         0          407             407             0               console-consumer-53dacc6c-b2f8-4f85-b0cd-374a865168eb /127.0.0.1      console-consumer
analitica       pedidos         1          290             290             0               console-consumer-53dacc6c-b2f8-4f85-b0cd-374a865168eb /127.0.0.1      console-consumer
analitica       pedidos         2          300             308             8               console-consumer-53dacc6c-b2f8-4f85-b0cd-374a865168eb /127.0.0.1      console-consumer
"""


def filas(salida):
    resultado = []
    for linea in salida.splitlines():
        columnas = linea.split()
        if len(columnas) < 7 or columnas[0] == "GROUP" or not columnas[2].isdigit():
            continue
        grupo, _, particion, confirmado, _, retraso, consumidor = columnas[:7]
        resultado.append((grupo, int(particion), int(confirmado), int(retraso),
                          None if consumidor == "-" else consumidor))
    return resultado


def resumen(salida):
    grupos = {}
    for grupo, particion, _, retraso, consumidor in filas(salida):
        datos = grupos.setdefault(grupo, {"retraso": 0, "sin_leer": []})
        datos["retraso"] += retraso
        if consumidor is None:
            datos["sin_leer"].append(particion)
    return grupos


def comprobar():
    datos = filas(SALIDA)
    assert len(datos) == 6, "hay seis líneas de datos: ni las cabeceras ni los avisos cuentan"
    assert datos[0] == ("almacen", 0, 1, 406, None), "la primera fila no tiene consumidor"
    assert datos[5][:4] == ("analitica", 2, 300, 8), "revisa los números de la última fila"
    assert datos[5][4].startswith("console-consumer-"), "la última fila sí tiene consumidor"
    assert resumen(SALIDA) == {
        "almacen": {"retraso": 1000, "sin_leer": [0, 1, 2]},
        "analitica": {"retraso": 8, "sin_leer": []},
    }, "suma el retraso de cada grupo y apunta las particiones sin consumidor"


if __name__ == "__main__":
    try:
        comprobar()
    except NotImplementedError as error:
        sys.exit(f"Sin resolver: {error}")
    except AssertionError as error:
        sys.exit(f"No pasa: {error}")
    print("Práctica superada")
