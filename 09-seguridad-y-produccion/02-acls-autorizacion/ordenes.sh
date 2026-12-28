#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este clúster usa sus propios puertos

# === Activar el autorizador en un laboratorio aislado ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --command-config /certs/admin.properties --create --if-not-exists --topic pedidos \
  --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --command-config /certs/admin.properties --create --if-not-exists \
  --topic pedidos-resumen --partitions 1 --replication-factor 1
for usuario in web cargador analista; do
  docker compose exec kafka /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
    --alter --entity-type users --entity-name "$usuario" \
    --add-config "SCRAM-SHA-512=[password=clave-$usuario-1]"
done

# === Todo deja de funcionar ===
# Falla a propósito: todavía no hay ninguna regla
echo "Topics visibles para web: $(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --command-config /certs/web.properties --list | grep -c .)"

printf '%s\n' 'C-17|{"pedido_id":"BR-0001","cliente_id":"C-17","total":"38.50"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/web.properties \
  --topic pedidos --reader-property parse.key=true \
  --reader-property 'key.separator=|' 2>&1 | grep -m1 Exception

# === Dar lo justo a la web ===
docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --add --allow-principal User:web \
  --operation WRITE --operation DESCRIBE --topic pedidos

printf '%s\n' 'C-17|{"pedido_id":"BR-0001","cliente_id":"C-17","total":"38.50"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/web.properties \
  --topic pedidos --command-property enable.idempotence=true \
  --reader-property parse.key=true --reader-property 'key.separator=|'

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --topic pedidos --partition 2 --offset earliest --max-messages 1 \
  --timeout-ms 30000 --formatter-property print.key=true \
  --formatter-property 'key.separator=|'

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/web.properties \
  --topic pedidos --partition 2 --offset earliest --max-messages 1 \
  --timeout-ms 30000

# === La trampa del consumidor: falta el permiso del grupo ===
docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --add --allow-principal User:cargador \
  --operation READ --operation DESCRIBE --topic pedidos

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/cargador.properties \
  --topic pedidos --group cargador-pedidos --from-beginning --max-messages 1 \
  --timeout-ms 30000

docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --add --allow-principal User:cargador \
  --operation READ --group cargador-pedidos

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/cargador.properties \
  --topic pedidos --group cargador-pedidos --from-beginning --max-messages 1 \
  --timeout-ms 30000 --formatter-property print.key=true \
  --formatter-property 'key.separator=|'

# === Prefijos en lugar de * ===
docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --add --allow-principal User:analista \
  --operation READ --operation DESCRIBE \
  --topic pedidos-resumen --resource-pattern-type prefixed

docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --add --allow-principal User:analista \
  --operation READ --group analista- --resource-pattern-type prefixed

printf '%s\n' '{"fecha":"2026-12-26","pedidos":1,"importe":"38.50"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --topic pedidos-resumen
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/analista.properties \
  --topic pedidos-resumen --group analista-resumen --from-beginning \
  --max-messages 1 --timeout-ms 30000
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/analista.properties \
  --topic pedidos --partition 2 --offset earliest --max-messages 1 --timeout-ms 30000

# === Listar y quitar reglas ===
docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --list

docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --remove --force --allow-principal User:web \
  --operation WRITE --topic pedidos

printf '%s\n' 'C-18|{"pedido_id":"BR-0002","cliente_id":"C-18","total":"12.00"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/web.properties \
  --topic pedidos --command-property enable.idempotence=true

# === Permitir solo desde una subred ===
docker compose exec kafka /opt/kafka/bin/kafka-features.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties describe |
  grep metadata.version

docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --add --allow-principal User:web \
  --allow-host 10.0.0.0/24 \
  --operation WRITE --operation DESCRIBE --topic pedidos

docker compose exec kafka /opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:29092 --command-config /certs/admin.properties \
  --list --principal User:web

docker compose exec -T kafka hostname -i
printf '%s\n' 'C-18|{"pedido_id":"BR-0002","cliente_id":"C-18","total":"12.00"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --command-config /certs/web.properties \
  --topic pedidos 2>&1 | grep -m1 Exception
