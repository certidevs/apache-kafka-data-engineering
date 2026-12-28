import csv
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal

import psycopg

totales = defaultdict(Decimal)
with open("datos/lineas_pedido.csv", encoding="utf-8", newline="") as fichero:
    for linea in csv.DictReader(fichero):
        importe = Decimal(linea["precio"]) * int(linea["unidades"])
        totales[linea["pedido_id"]] += importe * (1 - Decimal(linea["descuento"]))
euros = sum(t.quantize(Decimal("0.01"), ROUND_HALF_UP) for t in totales.values())

with psycopg.connect("host=localhost port=5432 dbname=brujula user=brujula "
                     "password=brujula") as bd:
    filas, distintos, suma = bd.execute(
        "SELECT count(*), count(DISTINCT pedido_id), sum(total) FROM pedidos").fetchone()

print(f"CSV:        {len(totales)} pedidos, {euros} €")
print(f"PostgreSQL: {filas} filas, {distintos} pedidos distintos, {suma} €")
