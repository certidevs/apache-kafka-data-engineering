# Chuleta de seguridad y producción

Todas las órdenes necesitan `--bootstrap-server` y, con seguridad activada, `--command-config fichero.properties`.

## ACL (`kafka-acls.sh`)

| Quieres | Opciones |
|---|---|
| Ver las reglas | `--list` |
| Permitir escribir | `--add --allow-principal User:web --operation WRITE --topic pedidos` |
| Permitir leer como grupo | `--add --allow-principal User:carga --operation READ --group cargador-pedidos` |
| Cubrir un prefijo | añade `--resource-pattern-type prefixed` |
| Limitar por red | `--allow-host 10.0.0.0/24` |
| Denegar | `--add --deny-principal User:analista --operation READ --topic pedidos` |
| Quitar | cambia `--add` por `--remove --force` |

## Usuarios SCRAM (`kafka-configs.sh`)

| Quieres | Opciones |
|---|---|
| Crear o cambiar | `--alter --add-config 'SCRAM-SHA-512=[password=...]' --entity-type users --entity-name web` |
| Listar | `--describe --entity-type users` |
| Borrar | `--alter --delete-config SCRAM-SHA-512 --entity-type users --entity-name web` |

## Operar el clúster

| Quieres | Orden |
|---|---|
| Ver el quórum | `kafka-metadata-quorum.sh describe --status` |
| Ver el retraso de cada controlador | `kafka-metadata-quorum.sh describe --replication` |
| Devolver el liderazgo al preferido | `kafka-leader-election.sh --election-type preferred --all-topic-partitions` |
| Proponer un reparto | `kafka-reassign-partitions.sh --topics-to-move-json-file topics.json --broker-list "1,2,3,4" --generate` |
| Aplicarlo con límite | `--reassignment-json-file plan.json --execute --throttle 50000000` |
| Comprobarlo y quitar el límite | `--reassignment-json-file plan.json --verify` |
| Ver versiones de funciones | `kafka-features.sh describe` |
| Finalizar una actualización | `kafka-features.sh upgrade --release-version <versión>` |

## Almacenamiento por capas

| Ajuste del topic | Para qué |
|---|---|
| `remote.storage.enable=true` | Copiar los segmentos cerrados al almacén remoto |
| `local.retention.ms` | Cuánto se queda en el disco del broker |
| `retention.ms` | Cuánto se conserva en total |

## Señales que vigilar

| Métrica | Qué indica |
|---|---|
| Particiones con réplicas atrasadas | Una réplica no sigue al líder |
| Particiones sin líder | Ni leer ni escribir en ellas |
| Retraso por grupo | El consumo no llega al ritmo |
| Disco libre | Sin disco, el broker se detiene |
