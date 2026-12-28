#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml

# === Los pedidos en el topic ===
docker compose down -v      # borra el broker anterior y sus topics
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic pedidos --partitions 3
docker compose exec kafka sh -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic pedidos --reader-property parse.key=true \
  --reader-property "key.separator=|" < /datos/pedidos.txt'
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos

# === Arrancarlo y pararlo ===
# Se queda leyendo: córtalo con Ctrl+C
mvn -q compile dependency:copy-dependencies
java -cp "target/classes:target/dependency/*" brujula.VentasPorCanal

# === Tardar demasiado entre dos llamadas ===
# Se queda leyendo: córtalo con Ctrl+C
mvn -q compile
java -cp "target/classes:target/dependency/*" brujula.ConsumidorLento

# Se queda leyendo: córtalo con Ctrl+C
MAX_POLL_RECORDS=100 java -cp "target/classes:target/dependency/*" brujula.ConsumidorLento

# === Un consumidor, un hilo ===
# Se queda leyendo: córtalo con Ctrl+C
mvn -q compile
java -cp "target/classes:target/dependency/*" brujula.DosHilos
