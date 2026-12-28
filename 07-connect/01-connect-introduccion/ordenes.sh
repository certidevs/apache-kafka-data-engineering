#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este usa los puertos 9092 y 8083
# En Windows, con Git Bash: export MSYS_NO_PATHCONV=1

# === El worker y su configuración ===
mkdir -p entrada
head -n 4 ../../datos/pedidos.csv > entrada/pedidos.csv
docker compose up -d --wait

# === Sin plugin.path, el conector no existe ===
# Falla a propósito: el worker todavía no sabe dónde están los conectores de ficheros
curl -s -X POST -H "Content-Type: application/json" \
  --data "@pedidos-fichero.json" localhost:8083/connectors | grep -o 'Failed[^,]*'
curl -s localhost:8083/connector-plugins | grep -o '"class":"[^"]*"'

cp variantes/connect-con-plugins.properties connect.properties
docker compose restart connect
docker compose up -d --wait
curl -s -X POST -H "Content-Type: application/json" \
  --data "@pedidos-fichero.json" localhost:8083/connectors

# === Worker, conector y tarea ===
curl -s -w '\n' localhost:8083/
curl -s -w '\n' localhost:8083/connectors
curl -s localhost:8083/connectors/pedidos-fichero/status | uv run python -m json.tool

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos-fichero \
  --from-beginning --max-messages 4 --command-property group.protocol=consumer

# === De vuelta a un fichero ===
curl -s -X POST -H "Content-Type: application/json" \
  --data "@copia-fichero.json" localhost:8083/connectors
sleep 10
docker compose exec connect cat /tmp/copia.csv

# === Parar el worker y seguir ===
curl -s localhost:8083/connectors/pedidos-fichero/offsets | grep -o '"position":[0-9]*'
docker compose stop connect
sed -n '5,6p' ../../datos/pedidos.csv >> entrada/pedidos.csv
docker compose start connect
docker compose up -d --wait
sleep 60
curl -s localhost:8083/connectors/pedidos-fichero/offsets | grep -o '"position":[0-9]*'
docker compose exec connect cat /tmp/copia.csv

# === El mismo mensaje, con y sin esquema ===
for n in pedidos-json pedidos-esquema; do
  curl -s -X POST -H "Content-Type: application/json" --data "@$n.json" localhost:8083/connectors
  echo
done

for topic in pedidos-fichero pedidos-json pedidos-esquema; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic $topic \
    --from-beginning --max-messages 2 --command-property group.protocol=consumer 2>/dev/null |
    tail -n 1
done

# === standalone o distributed ===
# Se queda en marcha: córtalo con Ctrl+C
docker compose run --rm --entrypoint /opt/kafka/bin/connect-standalone.sh connect \
  /config/standalone.properties /config/pedidos-standalone.properties

cp variantes/connect-sin-plugins.properties connect.properties   # deja el fichero como estaba
