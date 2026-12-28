# Chuleta de la consola

Las herramientas están en el contenedor: `docker compose exec kafka /opt/kafka/bin/<herramienta>`. Todas necesitan `--bootstrap-server localhost:9092`, que aquí no se repite.

## Laboratorio

| Quieres | Orden |
|---|---|
| Arrancar y esperar a que esté listo | `docker compose up -d --wait` |
| Ver los registros del broker | `docker compose logs -f kafka` |
| Entrar en el contenedor | `docker compose exec kafka bash` |
| Parar y borrar datos | `docker compose down -v` |

## Topics (`kafka-topics.sh`)

| Quieres | Opciones |
|---|---|
| Crear | `--create --topic pedidos --partitions 3 --replication-factor 1` |
| Crear sin fallar si ya existe | `--create --if-not-exists --topic pedidos` |
| Listar | `--list` |
| Ver particiones, líderes e ISR | `--describe --topic pedidos` |
| Ver particiones con réplicas atrasadas | `--describe --under-replicated-partitions` |
| Ver las que rechazan escrituras con `acks=all` | `--describe --under-min-isr-partitions` |
| Añadir particiones | `--alter --topic pedidos --partitions 6` |
| Borrar | `--delete --topic pedidos` |

## Mensajes

| Quieres | Orden |
|---|---|
| Escribir líneas | `kafka-console-producer.sh --topic pedidos` |
| Escribir con clave separada por `\|` | `kafka-console-producer.sh --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=\|'` |
| Leer desde el principio | `kafka-console-consumer.sh --topic pedidos --from-beginning` |
| Leer unos pocos y salir | `kafka-console-consumer.sh --topic pedidos --from-beginning --max-messages 5` |
| Salir si no llega nada | añade `--timeout-ms 5000` |
| Leer desde un offset | `kafka-console-consumer.sh --topic pedidos --partition 0 --offset 100` |
| Ver clave, partición y offset | añade `--formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true` |
| Leer como parte de un grupo | añade `--group almacen` |
| Saber el último offset de cada partición | `kafka-get-offsets.sh --topic pedidos --time -1` |
| Saber el primer offset disponible | `kafka-get-offsets.sh --topic pedidos --time -2` |

## Grupos (`kafka-consumer-groups.sh`)

| Quieres | Opciones |
|---|---|
| Listar | `--list` |
| Ver offsets y retraso | `--describe --group almacen` |
| Ver los miembros | `--describe --group almacen --members` |
| Ver todos los grupos | `--describe --all-groups` |
| Ensayar volver al principio | `--group almacen --topic pedidos --reset-offsets --to-earliest --dry-run` |
| Aplicarlo (con el grupo parado) | cambia `--dry-run` por `--execute` |
| Saltar al final | `--reset-offsets --to-latest --execute` |
| Ir a una fecha | `--reset-offsets --to-datetime 2026-03-01T00:00:00.000 --execute` |
| Retroceder 10 mensajes | `--reset-offsets --shift-by -10 --execute` |
| Borrar el grupo | `--delete --group almacen` |

Todos los `--reset-offsets` necesitan `--group` y `--topic`.

## Ajustes (`kafka-configs.sh`)

| Quieres | Opciones |
|---|---|
| Ver todos los ajustes de un topic | `--describe --entity-type topics --entity-name pedidos --all` |
| Cambiar la retención | `--alter --entity-type topics --entity-name pedidos --add-config retention.ms=86400000` |
| Volver al valor heredado | `--alter --entity-type topics --entity-name pedidos --delete-config retention.ms` |
| Borrar registros antiguos | `kafka-delete-records.sh --offset-json-file borrar.json` |
