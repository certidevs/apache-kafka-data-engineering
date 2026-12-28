# Chuleta del productor en Java

## Enviar

| Quieres | Código |
|---|---|
| Registro con clave | `new ProducerRecord<>("pedidos", clave, valor)` |
| Enviar sin esperar | `productor.send(registro, (datos, error) -> { ... })` |
| Enviar y esperar la respuesta (lento) | `productor.send(registro).get()` |
| Vaciar el búfer | `productor.flush()` |
| Cerrar | `try (var productor = new KafkaProducer<String, String>(props)) { ... }` |
| Serializador propio | implementa `Serializer<T>` y ponlo en `value.serializer` |
| Particionador propio | implementa `Partitioner` y ponlo en `partitioner.class` |

## Ajustes

| Ajuste | Valor predeterminado | Para qué |
|---|---|---|
| `acks` | `all` | Cuántas copias confirman antes de dar el envío por bueno |
| `enable.idempotence` | `true` | No duplica ni desordena al reintentar |
| `linger.ms` | `5` | Espera para juntar más registros en un lote |
| `batch.size` | `16384` | Tamaño máximo de cada lote, en bytes |
| `compression.type` | `none` | `gzip`, `snappy`, `lz4` o `zstd` |
| `max.in.flight.requests.per.connection` | `5` | Peticiones sin responder a la vez |
| `delivery.timeout.ms` | `120000` | Plazo total de un envío, con sus reintentos |
| `request.timeout.ms` | `30000` | Plazo de cada petición |
| `max.block.ms` | `60000` | Cuánto puede bloquearse `send()` |
| `buffer.memory` | `33554432` | Memoria para lo que aún no ha salido |
| `max.request.size` | `1048576` | Tamaño máximo de una petición |

## En el topic

| Ajuste | Para qué |
|---|---|
| `min.insync.replicas` | Con `acks=all`, copias sincronizadas mínimas para aceptar escrituras |
| `compression.type` | Fuerza una compresión o respeta la del productor (`producer`) |

## Errores frecuentes

| Excepción | Qué pasa |
|---|---|
| `TimeoutException` | No hay broker o el plazo se ha agotado |
| `RecordTooLargeException` | El registro supera el tamaño máximo |
| `NotEnoughReplicasException` | Faltan réplicas sincronizadas |
| `SerializationException` | El serializador no acepta el objeto |
