#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Para antes los demás laboratorios: este clúster usa sus propios puertos
# Usa los puertos 3000, 7071 a 7073, 9090, 9092, 9094, 9095 y 9308

# === Las cuatro señales de guardia ===
# El agente JMX que carga cada broker (no se sube al repositorio)
curl -fsSLo jmx_prometheus_javaagent-1.7.0.jar \
  https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar

# === Parar un broker y el cargador ===
docker compose up -d --wait
docker compose exec kafka-tools /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:29092 \
  --create --if-not-exists --topic pedidos --partitions 3 --replication-factor 3
cat datos/pedidos.txt | docker compose exec -T kafka-tools \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka1:29092 --topic pedidos \
  --reader-property parse.key=true --reader-property 'key.separator=|'

curl -fsS http://localhost:7071/metrics |
  grep -E '^kafka_(server_replicamanager_under|controller_offline)|quantile="0.99"'
echo "Series en kafka1: $(curl -fsS http://localhost:7071/metrics | grep -vcE '^(#|$)')"

docker compose stop kafka3
docker compose exec kafka-tools /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:29092 \
  --describe --topic pedidos
for puerto in 7071 7072; do
  curl -fsS http://localhost:$puerto/metrics |
    grep -E '^kafka_(server_replicamanager_under|controller_offline)'
done

docker compose start kafka3
docker compose up -d --wait

docker compose exec -T kafka-tools /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:29092 --topic pedidos --group cargador-pedidos \
  --from-beginning --max-messages 5 > /dev/null
docker compose exec -T kafka-tools /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 --describe --group cargador-pedidos |
  awk '{print} /^cargador/ {pendientes += $6} END {print "Pendientes: " pendientes}'

# === Una alerta que espera dos minutos ===
# La alerta necesita dos minutos de retraso: repite la consulta
curl -fsS http://localhost:9090/api/v1/alerts | uv run python -m json.tool
