# Chuleta de confluent-kafka

## Productor

| Quieres | Código |
|---|---|
| Crear | `Producer({"bootstrap.servers": "localhost:9092"})` |
| Encolar un mensaje | `productor.produce("pedidos", key="24", value=texto, on_delivery=entrega)` |
| Ejecutar las confirmaciones pendientes | `productor.poll(0)` |
| Esperar a que salga todo (devuelve los que quedan) | `productor.flush(10)` |
| Saber cuántos hay en cola | `len(productor)` |
| Cola local llena | captura `BufferError`, llama a `poll()` y reintenta |
| Función de entrega | `def entrega(error, mensaje): ...` |

## Consumidor

| Quieres | Código |
|---|---|
| Crear | `Consumer({"bootstrap.servers": "localhost:9092", "group.id": "almacen"})` |
| Suscribirte | `consumidor.subscribe(["pedidos"])` |
| Pedir un mensaje | `mensaje = consumidor.poll(1.0)` (puede ser `None`) |
| Comprobar si es un error | `mensaje.error()` |
| Leer sus datos | `topic()`, `partition()`, `offset()`, `key()`, `value()`, `headers()` |
| Confirmar un mensaje y esperar | `consumidor.commit(message=mensaje, asynchronous=False)` |
| Confirmar lo entregado hasta ahora | `consumidor.commit(asynchronous=False)` |
| Ver las particiones asignadas | `consumidor.assignment()` |
| Volver a un offset | `consumidor.seek(TopicPartition("pedidos", 0, 100))` |
| Salir del grupo | `consumidor.close()` |

## Administración

| Quieres | Código |
|---|---|
| Crear el cliente | `admin = AdminClient({"bootstrap.servers": "localhost:9092"})` |
| Crear un topic | `admin.create_topics([NewTopic("pedidos", num_partitions=3, replication_factor=1)])` |
| Esperar el resultado | `for futuro in futuros.values(): futuro.result()` |
| Ver los topics | `admin.list_topics(timeout=10).topics` |

## Ajustes que sorprenden

| Ajuste | Valor predeterminado en Python | Qué implica |
|---|---|---|
| `enable.idempotence` | `false` | Actívalo para no duplicar en los reintentos (en Java viene activado) |
| `partitioner` | `consistent_random` | Reparte las claves con CRC32: usa `murmur2_random` para coincidir con los productores Java |
| `auto.offset.reset` | `latest` | Un grupo nuevo no lee lo que ya había |
| `enable.auto.commit` | `true` | Confirma solo cada cierto tiempo aunque el trabajo no haya terminado |
