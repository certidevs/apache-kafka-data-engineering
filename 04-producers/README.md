# Producer API

| Carpeta | Qué hay |
|---|---|
| [`01-producer-api-basico`](01-producer-api-basico/) | **Producer API en Java.** `EnviarPedido.java` envía pedidos y muestra lo que responde el broker, también cuando está apagado. |
| [`02-serializacion`](02-serializacion/) | **Serialización de datos.** Un serializador propio para `Pedido`, los mismos bytes leídos desde Python y lo que pasa cuando cambia un campo. |
| [`03-particionado-estrategias`](03-particionado-estrategias/) | **Estrategias de particionado.** `Reparto.java` muestra qué partición recibe cada clave y `ModuloCliente.java` es un particionador propio. |
| [`04-acks-idempotencia`](04-acks-idempotencia/) | **Acks, idempotencia y transacciones.** Un clúster de tres nodos para ver qué se pierde con cada `acks` y cuándo los reintentos duplican. |
| [`05-batching-compresion`](05-batching-compresion/) | **Batching y compresión.** Mide lotes, `linger.ms` y compresión con `kafka-producer-perf-test.sh` sobre los pedidos del curso. |

Además:

- [Prácticas](practicas/) con sus soluciones.
- [Chuleta](chuleta.md) de órdenes y ajustes.
