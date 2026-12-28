from datetime import datetime

from comun import contexto, serializar

pedido = {
    "pedido_id": 56271, "cliente_id": 787,
    "fecha": datetime.fromisoformat("2025-12-31T21:43:00+01:00"),
    "canal": "App", "estado": "Entregado", "lineas": [], "total": "gratis",
}
try:
    serializar(pedido, contexto)
    print("Serializado")
except (TypeError, ValueError) as error:
    print(f"No se envía. {type(error).__name__}: {error}")
