#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === El mismo topic de las dos formas ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic precios --partitions 1
docker compose exec kafka bash -c "printf '101:129.90\n102:164.50\n101:119.90\n103:89.95\n102:NULL\n' | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic precios --reader-property parse.key=true --reader-property key.separator=: --reader-property null.marker=NULL"

# Pulsa Intro para ver la tabla y se cierra sola
mvn -q compile exec:exec "-Dmain=brujula.Precios"

# === Trocear los pedidos ===
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=|' < /datos/pedidos.txt"
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lineas-altas --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lineas-resto --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lineas-por-producto --partitions 3

# Se queda en marcha: córtalo con Ctrl+C
mvn -q compile exec:exec "-Dmain=brujula.Lineas" 2>&1 | grep -E "Ramas|->"

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "lineas-(altas|resto)"
