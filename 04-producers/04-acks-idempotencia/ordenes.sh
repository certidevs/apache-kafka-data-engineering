#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml
# Para antes el laboratorio de un nodo: el clúster usa los puertos 9092 a 9094

# === Un clúster de tres nodos ===
export COMPOSE_FILE=compose-cluster.yaml
docker compose up -d --wait
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 \
  --create --topic pedidos --replica-assignment 1:2:3,2:3:1,3:1:2 \
  --config min.insync.replicas=2

# === Envía con los tres ajustes ===
mvn -q compile dependency:copy-dependencies
java -cp "target/classes:target/dependency/*" brujula.TresAcks

# === Qué se pierde cuando cae el líder ===
docker compose pause kafka-1 kafka-3
java -cp "target/classes:target/dependency/*" brujula.TresAcks
docker compose kill kafka-2
docker compose unpause kafka-1 kafka-3
docker compose exec kafka-1 sh -c '/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 \
  --topic pedidos --partition 1 --offset earliest --timeout-ms 30000 \
  --formatter-property print.offset=true 2>/dev/null'

docker compose up -d --wait

# === Reintentos que duplican ===
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 \
  --create --topic reintentos --replica-assignment 2:3:1 \
  --config min.insync.replicas=2
mvn -q compile
docker compose pause kafka-3
java -cp "target/classes:target/dependency/*" brujula.Reintentos false
docker compose unpause kafka-3
docker compose exec kafka-1 sh -c '/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 \
  --topic reintentos --partition 0 --offset earliest --timeout-ms 10000 \
  --formatter-property print.offset=true 2>/dev/null'

docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 \
  --describe --topic reintentos

docker compose pause kafka-3
java -cp "target/classes:target/dependency/*" brujula.Reintentos true
docker compose unpause kafka-3
docker compose exec kafka-1 sh -c '/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 \
  --topic reintentos --partition 0 --offset earliest --timeout-ms 10000 \
  --formatter-property print.offset=true 2>/dev/null'

# === Hasta dónde llega la idempotencia ===
java -cp "target/classes:target/dependency/*" brujula.Reintentos true
docker compose exec kafka-1 sh -c '/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 \
  --topic reintentos --partition 0 --offset earliest --timeout-ms 10000 \
  --formatter-property print.offset=true 2>/dev/null'
