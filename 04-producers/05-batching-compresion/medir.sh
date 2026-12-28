# Cuatro ajustes del productor, tres vueltas cada uno, con los mismos pedidos
set -eu
export KAFKA_OPTS="${KAFKA_OPTS:-} --enable-native-access=ALL-UNNAMED"
T=/opt/kafka/bin
S=kafka:29092

# Envía 200.000 pedidos a un topic nuevo con los ajustes que reciba
envia() {
  topic=$1
  shift
  $T/kafka-topics.sh --bootstrap-server $S --create --topic "$topic" --partitions 3 > /dev/null
  $T/kafka-producer-perf-test.sh --bootstrap-server $S --topic "$topic" --num-records 200000 \
    --payload-file /datos/pedidos.txt --throughput -1 --command-property "$@" |
    awk -F'[ ,]+' '$3 == "sent" && $5 == "records/sec" && $9 == "ms" { ultimo = sprintf("%.0f %.1f", $4, $8) } END { if (ultimo == "") exit 1; print ultimo }'
}

# Borra topics de una ejecución anterior y espera a que desaparezcan
anteriores=$($T/kafka-topics.sh --bootstrap-server $S --list | grep -E '^(calentamiento|medir-[a-z0-9-]+-[0-9]+)$' || true)
for topic in $anteriores; do
  $T/kafka-topics.sh --bootstrap-server $S --delete --topic "$topic" > /dev/null
done
while $T/kafka-topics.sh --bootstrap-server $S --list | grep -Eq '^(calentamiento|medir-[a-z0-9-]+-[0-9]+)$'; do
  sleep 1
done

# La primera ejecución va más lenta y no se cuenta
envia calentamiento linger.ms=5 > /dev/null

: > /tmp/medidas
for vuelta in 1 2 3; do
  for ajuste in "base linger.ms=5" \
                "lotes batch.size=65536 linger.ms=20" \
                "zstd compression.type=zstd" \
                "lz4 compression.type=lz4"; do
    set -- $ajuste
    nombre=$1
    shift
    # De la última línea: mensajes por segundo y latencia media en milisegundos
    cifras=$(envia medir-$nombre-$vuelta "$@")
    echo "$nombre $cifras" >> /tmp/medidas
  done
done

# Mediana de las tres vueltas de un ajuste: columna 2, velocidad; columna 3, latencia
mediana() {
  awk -v n=$1 -v c=$2 '$1 == n {print $c}' /tmp/medidas | sort -n | sed -n 2p
}

for nombre in $(awk '!visto[$1]++ {print $1}' /tmp/medidas); do
  vueltas=$(awk -v n=$nombre '$1 == n {printf "%s ", $2}' /tmp/medidas)
  disco=$($T/kafka-log-dirs.sh --bootstrap-server $S --describe --topic-list medir-$nombre-1 |
    awk -F'"size":' '{for (i = 2; i <= NF; i++) if (match($i, /^[0-9]+/)) { total += substr($i, 1, RLENGTH); encontrado = 1 }} END {if (!encontrado) exit 1; printf "%.1f", total / 1000000}')
  echo "$nombre: $(mediana $nombre 2) mensajes/s, $(mediana $nombre 3) ms, $disco MB (vueltas: ${vueltas% })"
done
