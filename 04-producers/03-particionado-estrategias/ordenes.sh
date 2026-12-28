#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === La clave decide la partición ===
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic pedidos --partitions 3

mvn -q compile dependency:copy-dependencies
java -cp "target/classes:target/dependency/*" brujula.Reparto cliente

# === Python reparte distinto la misma clave ===
uv run --with confluent-kafka reparto.py

# === Sin clave, por tandas ===
java -cp "target/classes:target/dependency/*" brujula.Reparto sin-clave

# === Una clave mal elegida ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic por-canal --partitions 3
java -cp "target/classes:target/dependency/*" brujula.Reparto canal por-canal

# === Un particionador propio ===
mvn -q compile
java -Dparticionador=brujula.ModuloCliente -cp "target/classes:target/dependency/*" brujula.Reparto cliente
