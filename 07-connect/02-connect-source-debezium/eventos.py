import json
import sys


def resumen(fila):
    if fila is None:
        return "null"
    return f"cliente={fila['cliente_id']} estado={fila['estado']!r} total={fila['total']!r}"


for linea in sys.stdin:
    clave, separador, valor = linea.strip().partition("\t")
    if not separador:
        continue
    if valor == "null":
        print(f"{clave} sin valor")
        continue
    evento = json.loads(valor)
    print(f"{clave} op={evento['op']}")
    print("    antes:  ", resumen(evento["before"]))
    print("    despues:", resumen(evento["after"]))
