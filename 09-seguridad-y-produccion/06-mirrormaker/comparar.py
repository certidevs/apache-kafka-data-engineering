import json
import sqlite3
from pathlib import Path


def ids(ruta):
    lineas = Path(ruta).read_text(encoding="utf-8").splitlines()
    return [json.loads(x.split("|", 1)[-1])["pedido_id"] for x in lineas]


origen, destino = ids("origen.txt"), ids("destino.txt")
aceptados = set(ids("datos/pedidos.txt")) | set(ids("nuevos.txt"))

db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE ventas (pedido_id INTEGER PRIMARY KEY)")
db.executemany(
    "INSERT INTO ventas VALUES (?) ON CONFLICT DO NOTHING",
    [(i,) for i in origen + destino],
)
filas = db.execute("SELECT count(*) FROM ventas").fetchone()[0]

print(f"Lecturas en total: {len(origen) + len(destino)}")
print(f"Pedidos leídos dos veces: {len(set(origen) & set(destino))}")
print(f"Filas en la tabla: {filas}")
print(f"Pedidos aceptados que se han perdido: {len(aceptados - set(origen) - set(destino))}")
