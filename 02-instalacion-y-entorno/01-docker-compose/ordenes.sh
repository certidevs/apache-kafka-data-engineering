#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# === Arrancar el entorno ===
docker compose up -d --wait
docker compose ps --format "table {{.Service}}\t{{.Status}}"

# === Cargar los pedidos de Brújula ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property 'key.separator=|' < /datos/pedidos.txt"
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos

docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --group almacen \
  --from-beginning --max-messages 2000 > /dev/null"

# === Comprobar desde tu ordenador ===
uv run python comprobar.py

# === Abierto no es lo mismo que listo ===
docker compose down
docker compose up -d kafka
uv run python comprobar.py 2>&1 | tail -n 1
docker compose ps --format "table {{.Service}}\t{{.Status}}"

# === Las dos direcciones ===
docker compose exec kafka /opt/kafka/bin/kafka-cluster.sh list-endpoints \
  --bootstrap-server localhost:9092
docker compose exec kafka /opt/kafka/bin/kafka-cluster.sh list-endpoints \
  --bootstrap-server kafka:29092

docker compose up -d --wait
docker compose ps --format "table {{.Service}}\t{{.Status}}"
uv run python comprobar.py 2>&1 | tail -n 2

# === Borrar el contenedor no borra los mensajes ===
docker compose down
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos
