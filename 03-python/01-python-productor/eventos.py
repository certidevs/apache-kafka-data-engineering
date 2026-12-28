import csv
from collections import defaultdict
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from zoneinfo import ZoneInfo

MADRID = ZoneInfo("Europe/Madrid")


def filas(nombre):
    with open(f"datos/{nombre}.csv", encoding="utf-8", newline="") as fichero:
        return list(csv.DictReader(fichero))


def euros(importe):
    return str(importe.quantize(Decimal("0.01"), ROUND_HALF_UP))


def leer_pedidos():
    lineas = defaultdict(list)
    for linea in filas("lineas_pedido"):
        lineas[linea["pedido_id"]].append(linea)
    for fila in filas("pedidos"):
        total, detalle = Decimal(), []
        for x in lineas[fila["pedido_id"]]:
            precio, unidades = Decimal(x["precio"]), int(x["unidades"])
            total += precio * unidades * (1 - Decimal(x["descuento"]))
            detalle.append({"producto_id": int(x["producto_id"]), "unidades": unidades,
                            "precio": euros(precio), "descuento": x["descuento"]})
        fecha = datetime.fromisoformat(fila["fecha"]).replace(tzinfo=MADRID)
        yield fila["cliente_id"], {
            "pedido_id": int(fila["pedido_id"]), "cliente_id": int(fila["cliente_id"]),
            "fecha": fecha.isoformat(), "canal": fila["canal"], "estado": fila["estado"],
            "lineas": detalle, "total": euros(total),
        }
