from pathlib import Path

lineas = Path("datos/pedidos.txt").read_bytes().splitlines()
tamano = sum(map(len, lineas)) / len(lineas)
por_dia = 100_000 * tamano * 1.30 / 1e9

sin_niveles = por_dia * 730 * 3
local = por_dia * 7 * 3
remoto = por_dia * 730

print(f"Tamaño medio de {len(lineas)} pedidos: {tamano:.0f} bytes")
print(f"Todo en los brokers: {sin_niveles:.1f} GB")
print(f"Con niveles: {local:.1f} GB en los brokers y {remoto:.1f} GB en el almacén")
