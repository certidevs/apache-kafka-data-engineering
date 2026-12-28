#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este clúster usa sus propios puertos

# === Un clúster de tres nodos con un cuarto en la reserva ===
docker compose up -d --wait kafka-tools
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --create --if-not-exists \
  --topic pedidos --partitions 6 --replication-factor 3
cat datos/pedidos.txt | docker compose exec -T kafka-tools \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka1:29092 \
  --topic pedidos --reader-property parse.key=true \
  --reader-property 'key.separator=|'

# === Un broker nuevo llega vacío ===
docker compose up -d --wait kafka4
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server kafka1:29092 --describe --broker-list 4
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-reassign-partitions.sh \
  --bootstrap-server kafka1:29092 --topics-to-move-json-file /workspace/topics.json \
  --broker-list 1,2,3,4 --generate > propuesta.txt
cat propuesta.txt

# === Mueve las réplicas sin pausar la escritura ===
sed -n 2p propuesta.txt > actual.json
tail -n 1 propuesta.txt > plan.json
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-reassign-partitions.sh \
  --bootstrap-server kafka1:29092 --reassignment-json-file /workspace/plan.json \
  --execute --throttle 10000000
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-reassign-partitions.sh \
  --bootstrap-server kafka1:29092 --reassignment-json-file /workspace/plan.json --verify

docker compose exec -T kafka-tools /opt/kafka/bin/kafka-leader-election.sh \
  --bootstrap-server kafka1:29092 --election-type preferred --all-topic-partitions
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --topic pedidos

# === Más particiones, otro destino para las claves ===
cliente() {
  docker compose exec -T kafka-tools /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka1:29092 --topic pedidos --from-beginning --timeout-ms 15000 \
    --formatter-property print.partition=true --formatter-property print.key=true \
    --formatter-property print.value=false 2>/dev/null | grep -w 141 | sort | uniq -c
}
cliente
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --alter --topic pedidos --partitions 12
grep '^141|' datos/pedidos.txt | docker compose exec -T kafka-tools \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka1:29092 \
  --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=|'
cliente

# === Pon techo a un cliente y mídelo ===
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --create --topic carga-prueba \
  --partitions 1 --replication-factor 3
medir() {
  docker compose exec -T kafka-tools /opt/kafka/bin/kafka-producer-perf-test.sh \
    --bootstrap-server kafka1:29092 --topic carga-prueba --num-records 4096 \
    --record-size 1024 --throughput -1 --command-property client.id=cargador-prueba \
    2>/dev/null | tail -n 1
}
medir
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server kafka1:29092 --alter --entity-type clients \
  --entity-name cargador-prueba --add-config producer_byte_rate=131072
medir
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server kafka1:29092 --alter --entity-type clients \
  --entity-name cargador-prueba --delete-config producer_byte_rate

# === Para un nodo sin cortar las escrituras ===
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --under-replicated-partitions
docker compose stop --timeout 60 kafka4
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:29092 --describe --under-replicated-partitions --topic pedidos
docker compose start kafka4

# === Cuánto disco hace falta ===
uv run python calcular-disco.py
