# Chuleta del consumidor en Java

## Leer y confirmar

| Quieres | Código |
|---|---|
| Suscribirte | `consumer.subscribe(List.of("pedidos"), oyente)` |
| Leer | `var lote = consumer.poll(Duration.ofSeconds(1))` |
| Confirmar todo lo leído, esperando | `consumer.commitSync()` |
| Confirmar sin esperar | `consumer.commitAsync(callback)` |
| Confirmar un lote | `consumer.commitSync(lote.nextOffsets())` |
| Confirmar hasta un registro | `consumer.commitSync(Map.of(particion, new OffsetAndMetadata(offset + 1)))` |
| Volver a un offset | `consumer.seek(particion, offset)` |
| Ir al principio | `consumer.seekToBeginning(consumer.assignment())` |
| Buscar el offset de una fecha | `consumer.offsetsForTimes(Map.of(particion, instanteEnMs))` |
| Despertar un `poll()` desde otro hilo | `consumer.wakeup()` |

## Ajustes

| Ajuste | Valor predeterminado | Para qué |
|---|---|---|
| `auto.offset.reset` | `latest` | Desde dónde lee un grupo sin offsets |
| `enable.auto.commit` | `true` | Confirmación automática |
| `max.poll.records` | `500` | Registros por llamada a `poll()` |
| `max.poll.interval.ms` | `300000` | Tiempo máximo entre dos `poll()` antes de salir del grupo |
| `session.timeout.ms` | `45000` | Sin señales en este tiempo, el miembro se da por caído |
| `partition.assignment.strategy` | `RangeAssignor, CooperativeStickyAssignor` | Cómo se reparten las particiones en el protocolo clásico |
| `group.protocol` | `classic` | `consumer` usa el protocolo en el que reparte el broker |
| `isolation.level` | `read_uncommitted` | `read_committed` oculta las transacciones abortadas |

## Oyente de reequilibrios

| Método | Cuándo llega |
|---|---|
| `onPartitionsRevoked` | Antes de soltar particiones: confirma lo hecho |
| `onPartitionsLost` | Ya son de otro: no confirmes |
| `onPartitionsAssigned` | Al recibir particiones nuevas |

## Exactamente una vez: leer, transformar y escribir

| Paso | Código |
|---|---|
| Ajustes | `transactional.id` en el productor; `enable.auto.commit=false` e `isolation.level=read_committed` en el consumidor |
| Una vez, al arrancar | `producer.initTransactions()` |
| Por cada lote | `producer.beginTransaction()`, `send(...)` |
| Confirmar lo leído dentro de la transacción | `producer.sendOffsetsToTransaction(lote.nextOffsets(), consumer.groupMetadata())` |
| Cerrar el lote | `producer.commitTransaction()`; ante un error, `producer.abortTransaction()` |

## Share groups

| Quieres | Código u orden |
|---|---|
| Consumidor | `new KafkaShareConsumer<>(props)` |
| Confirmar uno a uno | `share.acknowledgement.mode=explicit` y `consumer.acknowledge(registro, AcknowledgeType.ACCEPT)` |
| Devolver para otro intento | `AcknowledgeType.RELEASE` |
| Descartar | `AcknowledgeType.REJECT` |
| Enviar las confirmaciones | `consumer.commitSync()` |
| Ver grupos | `kafka-share-groups.sh --describe --group almacen-tareas` |
