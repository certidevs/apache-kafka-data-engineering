# Schema Registry

| Carpeta | Qué hay |
|---|---|
| [`01-schema-registry-introduccion`](01-schema-registry-introduccion/) | **Introducción a Schema Registry.** Guarda el esquema de un pedido, envía en Avro, mira los bytes y comprueba qué pasa si el registro se para. |
| [`02-python-avro`](02-python-avro/) | **Avro desde Python.** Un cargador que envía pedidos en Avro y un lector que los entiende sin conocer el esquema de antemano. |
| [`03-avro-serializacion`](03-avro-serializacion/) | **Serialización con Avro.** Clases Java generadas desde `pedido.avsc` (ya con `cupon` y `moneda`), productor, consumidor y lector en Python. |
| [`04-evolucion-esquemas`](04-evolucion-esquemas/) | **Evolución de esquemas.** Prueba ocho cambios de esquema contra el registro y migra a un topic nuevo el que no es compatible. |
| [`05-contratos-eventos`](05-contratos-eventos/) | **Contratos de eventos.** El esquema como fichero en Git: publicar al integrar, comprobar la compatibilidad y producir sin registro automático. |
| [`06-json-schema-protobuf`](06-json-schema-protobuf/) | **JSON Schema y Protobuf.** El mismo pedido en Avro, JSON Schema y Protobuf: cuánto ocupa, qué se rechaza y cómo evoluciona cada uno. |

Además:

- [Prácticas](practicas/) con sus soluciones.
- [Chuleta](chuleta.md) de órdenes y ajustes.
