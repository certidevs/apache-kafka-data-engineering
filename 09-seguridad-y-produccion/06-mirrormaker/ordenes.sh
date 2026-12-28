#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este clúster usa sus propios puertos

# === Dos clústeres y un replicador ===
docker compose up -d --wait
docker compose exec tienda /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server tienda:29092 --create --topic pedidos \
  --partitions 3 --replication-factor 1
cat datos/pedidos.txt | docker compose exec -T tienda \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server tienda:29092 \
  --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=|'

# === El topic copiado se llama tienda.pedidos ===
total() {
  docker compose exec -T "$1" /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$1":29092 --topic "$2" |
    awk -F: -v nombre="$1 $2" '{s += $3} END {print nombre ": " s}'
}
total tienda pedidos
total analisis tienda.pedidos
docker compose exec analisis /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server analisis:29092 --describe --topic tienda.pedidos

# === El grupo del cargador en los dos clústeres ===

MAX_PEDIDOS=1000 uv run python leer_pedidos.py
sleep 15
docker compose exec tienda /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server tienda:29092 --describe --group cargador-pedidos
docker compose exec analisis /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server analisis:29092 --describe --group cargador-pedidos

# === Cae el centro de datos ===
docker compose stop mm2
head -n 50 datos/pedidos.txt | sed 's/"pedido_id": /"pedido_id": 9/' > nuevos.txt
cat nuevos.txt | docker compose exec -T tienda \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server tienda:29092 \
  --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=|'
total tienda pedidos
total analisis tienda.pedidos
docker compose kill tienda

KAFKA_BOOTSTRAP=localhost:19092 KAFKA_TOPIC=tienda.pedidos SALIDA=destino.txt \
  uv run python leer_pedidos.py

uv run python comparar.py
