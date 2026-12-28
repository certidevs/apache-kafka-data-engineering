# Kafka Streams

| Carpeta | Qué hay |
|---|---|
| [`01-streams-introduccion`](01-streams-introduccion/) | **Introducción a Kafka Streams.** Una aplicación que filtra los pedidos entregados, dos copias repartiéndose el trabajo y otra con su propio grupo. |
| [`02-kstream-ktable`](02-kstream-ktable/) | **KStream y KTable.** El mismo topic leído como flujo y como tabla, y pedidos troceados en líneas que se reparten en dos ramas. |
| [`03-streams-pruebas`](03-streams-pruebas/) | **Probar sin levantar Kafka.** `Topologias.java` y sus pruebas con `TopologyTestDriver`, que no necesitan un broker. |
| [`04-streams-stateful`](04-streams-stateful/) | **Operaciones con estado.** Ventas sumadas por canal con un almacén de estado y su changelog, y cómo empezar de cero. |
| [`05-streams-windowing`](05-streams-windowing/) | **Windowing en Kafka Streams.** Ventas por hora según la fecha del pedido, con gracia para los que llegan tarde. |
| [`06-streams-joins`](06-streams-joins/) | **Joins en Kafka Streams.** Líneas de pedido unidas al catálogo (con `KTable` y con `GlobalKTable`) y pedidos unidos a su pago en una ventana. |
| [`07-streams-errores`](07-streams-errores/) | **Errores en Kafka Streams.** Una aplicación que se para ante un mensaje roto y otra que lo aparta, lo cuenta y se detiene si son demasiados. |

Además:

- [Prácticas](practicas/) con sus soluciones.
- [Chuleta](chuleta.md) de órdenes y ajustes.
