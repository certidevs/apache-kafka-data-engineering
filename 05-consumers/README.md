# Consumer API

| Carpeta | Qué hay |
|---|---|
| [`01-consumer-api-basico`](01-consumer-api-basico/) | **Consumer API en Java.** Un consumidor que suma ventas por canal, otro que tarda demasiado entre dos `poll()` y el reparto en dos hilos. |
| [`02-consumer-groups`](02-consumer-groups/) | **Consumer groups.** `Miembro.java` entra en el grupo que le digas y `Tienda.java` envía pedidos para que veas crecer el retraso. |
| [`03-offsets-commit`](03-offsets-commit/) | **Offsets, commits y recuperación del consumidor.** Cargadores que caen a mitad para comparar cuándo confirmar, confirmación por partición y salto a un offset. |
| [`04-rebalanceo-estrategias`](04-rebalanceo-estrategias/) | **Rebalanceo y estrategias de asignación.** Tres consumidores en un programa para comparar el protocolo clásico con el nuevo y reiniciar sin mover particiones. |
| [`05-transacciones-exactly-once`](05-transacciones-exactly-once/) | **Transacciones y exactly-once.** `Importes.java` calcula y escribe con transacción o sin ella, y `Contar.java` cuenta si hay repetidos. |
| [`06-share-groups`](06-share-groups/) | **Repartir tareas con share groups.** `Almacen.java` reparte avisos con un consumer group o con un share group, con reintentos y topic de fallidos. |

Además:

- [Prácticas](practicas/) con sus soluciones.
- [Chuleta](chuleta.md) de órdenes y ajustes.
