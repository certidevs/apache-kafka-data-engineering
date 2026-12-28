#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Diez pedidos, tres rotos ===
docker compose down -v
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic importes --partitions 3
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pedidos-apartados --partitions 3
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true --reader-property 'key.separator=|' < /datos/pedidos-rotos.txt"

# === La aplicación que se para ===
# Se queda en marcha: córtalo con Ctrl+C
mvn -q compile exec:exec "-Dmain=brujula.Importes" 2>&1 | grep -E "caught|->"

# === Apartar en vez de parar ===
# Se queda en marcha: córtalo con Ctrl+C
mvn -q compile exec:exec "-Dmain=brujula.Apartar" 2>&1 | grep -E "caught|->|Apartados"

docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic importes

# === Lo que guarda el topic de apartados ===
docker compose exec kafka bash -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pedidos-apartados --from-beginning --max-messages 3 --formatter-property print.headers=true --formatter-property print.value=false 2>/dev/null | tr ',' '\n' | grep -E '^__streams\.errors\.(exception|message|topic|partition|offset)'"

# === Probar el caso roto ===
mvn -q test
