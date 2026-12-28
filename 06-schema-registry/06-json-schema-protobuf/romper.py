import json

from comun import serializar

casos = {}
with open("datos/pedidos-rotos.txt", encoding="utf-8") as fichero:
    for linea in fichero:
        try:
            pedido = json.loads(linea.split("|", 1)[1])
        except json.JSONDecodeError:
            continue  # el JSON cortado no llega a ningún serializador
        if "cliente_id" not in pedido:
            casos["Pedido sin cliente_id"] = pedido
        if pedido["total"] == "gratis":
            casos['Pedido con total "gratis"'] = pedido

for nombre, pedido in casos.items():
    print(nombre)
    for formato in ("avro", "json", "proto"):
        try:
            serializar(formato, pedido)
            print(f"  {formato:<6}se acepta")
        except Exception as error:
            print(f"  {formato:<6}{type(error).__name__}: {str(error)[:70]}")
