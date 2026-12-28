#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Prepara el proyecto ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic pedidos --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic pedidos

# === Envía tres pedidos ===
mvn -q compile dependency:copy-dependencies
java -cp "target/classes:target/dependency/*" brujula.EnviarPedido

# === Si el broker no responde ===
# Sin broker, el envío falla al pasar el plazo (3000 ms en este ejemplo)
docker compose stop kafka
java -cp "target/classes:target/dependency/*" brujula.EnviarPedido 3000

docker compose start kafka
