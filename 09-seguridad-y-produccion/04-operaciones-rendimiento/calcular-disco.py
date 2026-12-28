from math import ceil
from pathlib import Path

lineas = Path("datos/pedidos.txt").read_bytes().splitlines()
tamano = ceil(sum(map(len, lineas)) / len(lineas))
pedidos_dia, dias, replicas, brokers = 100_000, 30, 3, 4

base = pedidos_dia * tamano * dias * replicas
total = base * 1.30

print(f"Tamaño medio de {len(lineas)} pedidos: {tamano} bytes")
print(f"{pedidos_dia} x {tamano} x {dias} días x {replicas} réplicas = {base / 1e9:.2f} GB")
print(f"Con margen: {total / 1e9:.2f} GB, {total / brokers / 1e9:.2f} GB por broker")
