#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este añade Schema Registry en el puerto 8081
# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === El registro y el proyecto Maven ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3

# === De un fichero .avsc a una clase ===
mvn -q clean compile
ls target/generated-sources/avro/es/brujula

# === El productor con clases generadas ===
mvn -q compile exec:java -Dexec.mainClass=es.brujula.Productor

uv run python lector.py

# === El consumidor y specific.avro.reader ===
mvn -q compile exec:java -Dexec.mainClass=es.brujula.Consumidor
mvn -q compile exec:java -Dexec.mainClass=es.brujula.Consumidor -Dexec.args=generico

# === Opcional y con valor por defecto ===
mvn -q clean compile exec:java -Dexec.mainClass=es.brujula.Opcionales

# === Lo que deja de compilar ===
cp variantes/pedido-con-importe.avsc src/main/avro/pedido.avsc
mvn -q clean compile      # falla: el código pide getTotal()
cp variantes/pedido.avsc src/main/avro/pedido.avsc
