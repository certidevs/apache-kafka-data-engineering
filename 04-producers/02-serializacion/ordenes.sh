#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Prepara el topic y el proyecto ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --if-exists --topic pedidos
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic pedidos --partitions 3

# === Envía el pedido y léelo ===
mvn -q compile dependency:copy-dependencies
java -cp "target/classes:target/dependency/*" brujula.EnviarObjeto
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic pedidos --partition 1 --offset earliest --max-messages 1
java -cp "target/classes:target/dependency/*" brujula.LeerPedidos

# === Los mismos bytes desde Python ===
uv run --with confluent-kafka leer_pedido.py

# === Un lector que espera otra cosa ===
mvn -q compile
java -cp "target/classes:target/dependency/*" brujula.LeerComoLong

# === Cambia un campo y nadie avisa ===
docker compose exec kafka sh -c "head -n 1 /datos/pedidos.txt | sed 's/cliente_id/customer_id/' |
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pedidos \
  --reader-property parse.key=true --reader-property 'key.separator=|'"
java -cp "target/classes:target/dependency/*" brujula.LeerPedidos
