from cambios import CAMBIOS, PEDIDO, cambiado, esquema, registro

NIVELES = ["BACKWARD", "FORWARD", "FULL"]

registro.register_schema("pedidos-value", esquema(PEDIDO))
respuestas = {nombre: [] for nombre in CAMBIOS}
for nivel in NIVELES:
    registro.set_compatibility("pedidos-value", nivel)
    for nombre, cambio in CAMBIOS.items():
        sirve = registro.test_compatibility("pedidos-value", esquema(cambiado(cambio)))
        respuestas[nombre].append("sí" if sirve else "NO")
registro.set_compatibility("pedidos-value", "BACKWARD")

print(f"{'cambio':<12}" + "".join(f"{nivel:<10}" for nivel in NIVELES))
for nombre, fila in respuestas.items():
    print(f"{nombre:<12}" + "".join(f"{r:<10}" for r in fila))
