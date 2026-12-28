#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Diez pedidos, tres rotos ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic 'pedidos|pedidos.dlq' --if-exists
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos.dlq --partitions 1
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property key.separator="|" < /datos/pedidos-rotos.txt'
docker compose exec postgres psql -U brujula -d brujula -c "DROP TABLE IF EXISTS pedidos"
docker compose exec postgres psql -U brujula -d brujula -c "CREATE TABLE pedidos (
  pedido_id int PRIMARY KEY, cliente_id int, fecha timestamptz, canal text, estado text,
  total numeric(10, 2))"

# === Un mensaje roto lo para todo ===
uv run python cargar_simple.py
uv run python cargar_simple.py
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group cargador

# === Apartar con motivo ===
uv run python cargar_dlq.py
docker compose exec postgres psql -U brujula -d brujula -c "SELECT count(*) FROM pedidos"

# === Arreglar uno y devolverlo ===
uv run python devolver.py

# === Si la base de datos no responde ===
docker compose stop postgres
uv run python cargar_dlq.py

# En otra terminal, mientras cargar_dlq.py reintenta
docker compose start postgres

# === Que alguien se entere ===
uv run python vigilar.py
