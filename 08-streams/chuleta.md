# Chuleta de Kafka Streams

## Operaciones

| Quieres | DSL |
|---|---|
| Leer un topic como flujo | `builder.stream("pedidos")` |
| Leerlo como tabla | `builder.table("productos")` |
| Tabla con todo el topic en cada instancia | `builder.globalTable("productos")` |
| Filtrar y transformar valores | `filter`, `mapValues`, `flatMapValues` |
| Cambiar la clave (obliga a repartir) | `selectKey`, `map`, `groupBy` |
| Separar en ramas | `split().branch(...).defaultBranch(...)` |
| Unir flujos | `merge` |
| Agrupar | `groupByKey()` o `groupBy(...)` |
| Contar, sumar, acumular | `count`, `reduce`, `aggregate` |
| Unir con una tabla | `join`, `leftJoin` |
| Escribir | `to("salida")` o `toStream().to(...)` |

## Ventanas

| Tipo | Código |
|---|---|
| Fija | `TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1))` |
| Saltarina | añade `.advanceBy(Duration.ofMinutes(15))` |
| Deslizante | `SlidingWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(10))` |
| De sesión | `SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(30))` |
| Admitir retrasos | cambia `ofSizeWithNoGrace` por `ofSizeAndGrace` |

## Ajustes

| Ajuste | Valor predeterminado | Para qué |
|---|---|---|
| `application.id` | (obligatorio) | Nombre de la aplicación, del grupo y de los topics internos |
| `processing.guarantee` | `at_least_once` | `exactly_once_v2` para no duplicar |
| `num.stream.threads` | `1` | Hilos de proceso |
| `commit.interval.ms` | `30000` | Cada cuánto confirma |
| `statestore.cache.max.bytes` | `10485760` | Caché que junta actualizaciones |
| `num.standby.replicas` | `0` | Copias del estado en otras instancias |
| `deserialization.exception.handler` | falla | `LogAndContinueExceptionHandler` para saltar lo que no se puede leer |
| `processing.exception.handler` | falla | `LogAndContinueProcessingExceptionHandler` para saltar los errores del proceso |
| `errors.dead.letter.queue.topic.name` | sin topic | Aparta los registros que fallan |

## Probar sin Kafka

| Paso | Código |
|---|---|
| Motor | `new TopologyTestDriver(topologia, props)` |
| Entrada | `motor.createInputTopic("pedidos", new StringSerializer(), new StringSerializer())` |
| Salida | `motor.createOutputTopic("salida", new StringDeserializer(), new StringDeserializer())` |
| Enviar y leer | `entrada.pipeInput(clave, valor)`, `salida.readKeyValue()` |
| Ver el estado | `motor.getKeyValueStore("nombre")` |
