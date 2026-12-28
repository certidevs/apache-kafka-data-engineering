# Fundamentos

| Carpeta | Qué hay |
|---|---|
| [`01-introduccion-event-streaming`](01-introduccion-event-streaming/) | **Introducción al event streaming.** Arranca Kafka, crea el topic `pedidos`, envía tres pedidos y léelos con varios grupos de consumidores. |
| [`02-topics-particiones-offsets`](02-topics-particiones-offsets/) | **Topics, particiones y offsets.** Carga los 6273 pedidos en un topic de tres particiones, mira dónde cae cada cliente y añade una cuarta. |
| [`03-arquitectura-brokers`](03-arquitectura-brokers/) | **Arquitectura de brokers y controladores KRaft.** Consulta quién es el controlador, qué líder tiene cada partición y cómo se guardan los mensajes en disco. |
| [`04-replicacion-durabilidad`](04-replicacion-durabilidad/) | **Replicación, confirmaciones y límites de durabilidad.** Tres nodos con tres copias de cada partición: apaga uno, luego dos, y comprueba qué se puede escribir y leer. |

Además:

- [Prácticas](practicas/) con sus soluciones.
