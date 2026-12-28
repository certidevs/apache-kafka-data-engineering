# Kafka desde Python

| Carpeta | Qué hay |
|---|---|
| [`01-python-productor`](01-python-productor/) | **Enviar pedidos con Python.** Productores en Python que fallan y se corrigen: sin `flush()`, con la cola llena y con Kafka caído. |
| [`02-python-consumidor`](02-python-consumidor/) | **Leer pedidos con Python.** `informe.py` cuenta pedidos por canal dentro de un grupo y `almacen.py` confirma después de trabajar. |
| [`03-python-carga-sin-duplicados`](03-python-carga-sin-duplicados/) | **Cargar en PostgreSQL sin duplicar.** Carga los pedidos en PostgreSQL y provoca fallos para ver duplicados, y cómo se evitan con una clave y `ON CONFLICT`. |
| [`04-python-errores-dlq`](04-python-errores-dlq/) | **Apartar los pedidos que fallan.** Un cargador que aparta en `pedidos.dlq` lo que no puede procesar, un programa que devuelve lo arreglado y otro que avisa. |

Además:

- [Prácticas](practicas/) con sus soluciones.
- [Chuleta](chuleta.md) de órdenes y ajustes.
