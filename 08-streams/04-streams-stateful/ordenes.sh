#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Sumar por canal ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ventas-por-canal --partitions 3
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=|' < /datos/pedidos.txt"

# Con la aplicación en marcha: Intro muestra el resultado y salir la cierra
mvn -q compile exec:exec "-Dmain=brujula.VentasPorCanal"

# === Dónde están las sumas ===
rm -rf estado   # en PowerShell: Remove-Item -Recurse -Force estado
mvn -q compile exec:exec "-Dmain=brujula.VentasPorCanal"

# === Por qué no salen todos los pasos ===
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic ventas-por-canal

# === Cambiar la topología con sumas guardadas ===
# Con la aplicación cerrada
rm -rf estado
sleep 45
docker compose exec kafka /opt/kafka/bin/kafka-streams-application-reset.sh --bootstrap-server localhost:9092 --application-id brujula-ventas --input-topics pedidos
