#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === El calculador ===
docker compose down -v      # borra el broker anterior y sus topics
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property "key.separator=|" < /datos/pedidos.txt'

for t in importes-sin importes-con; do
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --topic $t --partitions 3
done

# === Sin transacción hay repetidos ===
mvn -q compile dependency:copy-dependencies
CAER_EN=3250 java -cp "target/classes:target/dependency/*" brujula.Importes sin
java -cp "target/classes:target/dependency/*" brujula.Importes sin
java -cp "target/classes:target/dependency/*" brujula.Contar importes-sin

# === Con transacción, una sola vez ===
CAER_EN=3250 java -cp "target/classes:target/dependency/*" brujula.Importes con
java -cp "target/classes:target/dependency/*" brujula.Contar importes-con

java -cp "target/classes:target/dependency/*" brujula.Importes con
java -cp "target/classes:target/dependency/*" brujula.Contar importes-con
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic importes-con
