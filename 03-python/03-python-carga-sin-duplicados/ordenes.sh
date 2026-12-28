#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === PostgreSQL al lado de Kafka ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic pedidos --if-exists
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property key.separator="|" < /datos/pedidos.txt'

docker compose exec postgres psql -U brujula -d brujula -c "CREATE TABLE pedidos (
  pedido_id int, cliente_id int, fecha timestamptz, canal text, estado text,
  total numeric(10, 2))"

# === Cargar con INSERT ===
uv run python cargar_sin_clave.py --caer
uv run python cargar_sin_clave.py
uv run python cuadrar.py

# === Que escribir dos veces no duplique ===
docker compose exec postgres psql -U brujula -d brujula -c "TRUNCATE pedidos"
docker compose exec postgres psql -U brujula -d brujula \
  -c "ALTER TABLE pedidos ADD PRIMARY KEY (pedido_id)"
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --delete --group carga

uv run python cargar.py --caer
uv run python cargar.py
uv run python cuadrar.py

# === Primero la base de datos, después el offset ===
docker compose exec postgres psql -U brujula -d brujula -c "TRUNCATE pedidos"
uv run python cargar_lotes.py --caer --al-reves
uv run python cargar_lotes.py
uv run python cuadrar.py

# === Por lotes se tarda menos ===
docker compose exec postgres psql -U brujula -d brujula -c "TRUNCATE pedidos"
uv run python cargar_lotes.py 1
docker compose exec postgres psql -U brujula -d brujula -c "TRUNCATE pedidos"
uv run python cargar_lotes.py 1000
