# Chuleta de Kafka Connect

## API REST (`localhost:8083`)

| Quieres | Petición |
|---|---|
| Ver los plugins instalados | `GET /connector-plugins` |
| Comprobar una configuración | `PUT /connector-plugins/<clase>/config/validate` |
| Crear o cambiar un conector | `PUT /connectors/<nombre>/config` |
| Ver todos con su estado | `GET /connectors?expand=status` |
| Ver el estado de uno | `GET /connectors/<nombre>/status` |
| Reiniciar solo lo que ha fallado | `POST /connectors/<nombre>/restart?includeTasks=true&onlyFailed=true` |
| Pausar, parar o reanudar | `PUT /connectors/<nombre>/pause`, `/stop` o `/resume` |
| Ver los offsets | `GET /connectors/<nombre>/offsets` |
| Cambiarlos (con el conector parado) | `PATCH /connectors/<nombre>/offsets` |
| Borrarlos (con el conector parado) | `DELETE /connectors/<nombre>/offsets` |
| Borrar el conector | `DELETE /connectors/<nombre>` |

## Ajustes del conector

| Ajuste | Para qué |
|---|---|
| `connector.class` | Qué conector es |
| `tasks.max` | Máximo de tareas |
| `topics` o `topics.regex` | Qué lee un sink |
| `key.converter` y `value.converter` | Cómo se traducen claves y valores |
| `errors.tolerance` | `all` para seguir a pesar de los errores de conversión y transformación |
| `errors.log.enable` | Escribir los errores en el registro del worker |
| `errors.deadletterqueue.topic.name` | Topic donde apartar lo que un sink no puede procesar |
| `errors.deadletterqueue.context.headers.enable` | Añadir el motivo en las cabeceras |

## Transforms

| Transform | Ajustes |
|---|---|
| `ReplaceField$Value` | `exclude`, `include`, `renames` |
| `InsertField$Value` | `static.field`, `static.value` |
| `MaskField$Value` | `fields`, `replacement` |
| `RegexRouter` | `regex`, `replacement` |
| `Filter` con `RecordIsTombstone` | `predicate`, `negate` |
| `ExtractNewRecordState` (Debezium) | `delete.tombstone.handling.mode` |

Se declaran con `transforms=a,b` y `transforms.a.type=org.apache.kafka.connect.transforms.<nombre>`.
