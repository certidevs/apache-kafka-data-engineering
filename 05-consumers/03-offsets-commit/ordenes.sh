#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === El programa que se muere ===
docker compose down -v      # borra el broker anterior y sus topics
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property "key.separator=|" < /datos/pedidos.txt'

# === Tres formas de confirmar ===
mvn -q compile dependency:copy-dependencies
for modo in auto antes despues; do
  CAER_EN=3250 java -cp "target/classes:target/dependency/*" brujula.Cargador $modo
  java -cp "target/classes:target/dependency/*" brujula.Cargador $modo
done

mvn -q compile
java -cp "target/classes:target/dependency/*" brujula.Recuento

# === Confirmar lo que has hecho ===
mvn -q compile
java -cp "target/classes:target/dependency/*" brujula.PorParticion

# === Confirmar mensaje a mensaje ===
mvn -q compile
java -cp "target/classes:target/dependency/*" brujula.CosteCommit

# === Saltar a un punto ===
mvn -q compile
java -cp "target/classes:target/dependency/*" brujula.Releer
