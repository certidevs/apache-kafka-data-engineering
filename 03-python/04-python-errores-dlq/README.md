# Apartar los pedidos que fallan

Un cargador que aparta en `pedidos.dlq` lo que no puede procesar, un programa que devuelve lo arreglado y otro que avisa.
`compose.yaml` levanta Kafka y PostgreSQL; las órdenes están en `ordenes.sh`.
