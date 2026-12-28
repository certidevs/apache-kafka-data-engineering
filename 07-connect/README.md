# Kafka Connect

| Carpeta | Qué hay |
|---|---|
| [`01-connect-introduccion`](01-connect-introduccion/) | **Introducción a Kafka Connect.** Un worker de Kafka Connect que copia un CSV a un topic y el topic a otro fichero, en modo distributed y standalone. |
| [`02-connect-source-debezium`](02-connect-source-debezium/) | **Conectores source y Debezium CDC.** Debezium lee los cambios de PostgreSQL: carga inicial, altas, cambios, borrados y el hueco de replicación. |
| [`03-connect-transforms`](03-connect-transforms/) | **Single Message Transforms (SMT).** Filtrar, aplanar, renombrar y redirigir los eventos de Debezium sin escribir un programa. |
| [`04-connect-sink`](04-connect-sink/) | **Conectores sink.** Debezium saca los cambios de una base de datos y un sink JDBC los escribe en otra, con borrados incluidos. |
| [`05-connect-errores-dlq`](05-connect-errores-dlq/) | **Cuando un conector falla.** Un mensaje roto detiene un sink: saltarlo moviendo el offset, tolerarlo, apartarlo en una cola de fallidos y vigilar. |

Además:

- [Prácticas](practicas/) con sus soluciones.
- [Chuleta](chuleta.md) de órdenes y ajustes.
