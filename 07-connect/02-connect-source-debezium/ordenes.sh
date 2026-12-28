#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este usa los puertos 9092 y 8083
# En Windows, con Git Bash: export MSYS_NO_PATHCONV=1
docker compose up -d --wait

# === La tarea que no arranca ===
# La tarea falla a propósito: la imagen de PostgreSQL no trae decoderbufs
curl -s -X PUT -H "Content-Type: application/json" --data "@tienda-sin-plugin.json" \
  http://localhost:8083/connectors/tienda/config; echo
sleep 10
curl -s localhost:8083/connectors/tienda/status | grep -o '"state":"[A-Z]*"'
curl -s localhost:8083/connectors/tienda/status | sed 's/\\"/"/g' | grep -o 'ERROR: [^\]*'

# === La carga inicial ===
curl -s -X PUT -H "Content-Type: application/json" --data "@tienda.json" \
  localhost:8083/connectors/tienda/config; echo
sleep 10
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic tienda.public.pedidos \
  --from-beginning --max-messages 1 --command-property group.protocol=consumer |
  uv run python -m json.tool

# === Altas, cambios y borrados ===
docker compose exec postgres psql -U postgres -d tienda \
  -c "INSERT INTO pedidos VALUES (56274, 408, 'cliente408@example.com', 'Tienda',
      'Pendiente', 31.85, '2026-01-01 10:15+01')" \
  -c "UPDATE pedidos SET estado = 'Enviado' WHERE pedido_id = 56274" \
  -c "DELETE FROM pedidos WHERE pedido_id = 56271"

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic tienda.public.pedidos \
  --from-beginning --max-messages 7 --command-property group.protocol=consumer \
  --formatter-property print.key=true | uv run python eventos.py

# === La fila anterior completa ===
docker compose exec postgres psql -U postgres -d tienda \
  -c "ALTER TABLE pedidos REPLICA IDENTITY FULL" \
  -c "UPDATE pedidos SET estado = 'Entregado' WHERE pedido_id = 56274"
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic tienda.public.pedidos \
  --from-beginning --max-messages 8 --command-property group.protocol=consumer \
  --formatter-property print.key=true | uv run python eventos.py | tail -n 3

# === El conector parado llena el disco ===
curl -s -X PUT localhost:8083/connectors/tienda/stop
docker compose exec postgres psql -U postgres -d tienda \
  -c "CREATE TABLE relleno AS SELECT md5(n::text) AS t FROM generate_series(1,500000) n" \
  -c "SELECT slot_name, active, wal_status, pg_size_pretty(
        pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retenido
      FROM pg_replication_slots"

curl -s -X DELETE localhost:8083/connectors/tienda
docker compose exec postgres psql -U postgres -d tienda \
  -c "SELECT pg_drop_replication_slot('debezium')"
