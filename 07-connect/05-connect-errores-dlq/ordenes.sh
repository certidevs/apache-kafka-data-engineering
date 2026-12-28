#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este usa los puertos 9092 y 8083
# En Windows, con Git Bash: export MSYS_NO_PATHCONV=1

# === El laboratorio ===
docker compose up -d --wait
enviar() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic pedidos-rotos \
    --reader-property parse.key=true --reader-property 'key.separator=|'
}
head -n 2 ../../datos/pedidos-rotos.txt | enviar

curl -s -X PUT -H "Content-Type: application/json" --data "@fichero.json" \
  localhost:8083/connectors/fichero/config

# === RUNNING y nada llega ===
sleep 10
docker compose exec connect wc -l /tmp/pedidos.txt

tail -n +3 ../../datos/pedidos-rotos.txt | enviar
sleep 10
curl -s localhost:8083/connectors/fichero/status | grep -o '"state":"[A-Z]*"'
curl -s localhost:8083/connectors/fichero/status | grep -o 'Unexpected[^\]*' | head -n 1

curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST "localhost:8083/connectors/fichero/restart?includeTasks=true&onlyFailed=true"
sleep 10
curl -s localhost:8083/connectors/fichero/status | grep -o '"state":"[A-Z]*"'

# === Saltar el mensaje ===
curl -s -X PUT localhost:8083/connectors/fichero/stop
curl -s -w '\n' localhost:8083/connectors/fichero/offsets
curl -s -w '\n' -X PATCH -H "Content-Type: application/json" \
  localhost:8083/connectors/fichero/offsets --data \
  '{"offsets":[{"partition":{"kafka_topic":"pedidos-rotos","kafka_partition":0},
  "offset":{"kafka_offset":3}}]}'
curl -s -X PUT localhost:8083/connectors/fichero/resume
sleep 10
docker compose exec connect grep -o 'pedido_id=[0-9]*' /tmp/pedidos.txt

# === Tolerar es perder en silencio ===
curl -s -X PUT -H "Content-Type: application/json" --data "@tolerante.json" \
  localhost:8083/connectors/tolerante/config; echo
sleep 10
docker compose exec connect wc -l /tmp/tolerante.txt
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic pedidos-rotos
curl -s localhost:8083/connectors/tolerante/status | grep -o '"state":"[A-Z]*"'

# === Una cola de fallidos ===
curl -s -X PUT -H "Content-Type: application/json" --data "@con-cola.json" \
  localhost:8083/connectors/con-cola/config; echo
sleep 10
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic pedidos-rotos-dlq --from-beginning \
  --max-messages 1 --formatter-property print.headers=true \
  --formatter-property print.value=false 2>/dev/null |
  grep -oE '__connect.errors.(offset|stage):[^,]*|^Caused by: com.*'

# === Reiniciar cuando la causa ha desaparecido ===
curl -s -X PUT -H "Content-Type: application/json" --data "@informes.json" \
  localhost:8083/connectors/informes/config; echo
sleep 10
docker compose exec connect mkdir /tmp/informes
curl -s -o /dev/null -w '%{http_code}\n' \
  -X POST "localhost:8083/connectors/informes/restart?includeTasks=true&onlyFailed=true"
sleep 10
curl -s localhost:8083/connectors/informes/status | grep -o '"state":"[A-Z]*"'

# === Un guion que vigila ===
# vigilar.py termina con código 1 si hay algo caído
sed -n 3p ../../datos/pedidos-rotos.txt | enviar
sleep 10
uv run python vigilar.py
echo $?
