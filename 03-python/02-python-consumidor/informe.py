import json
import sys
from collections import Counter

from confluent_kafka import Consumer

GRUPO = sys.argv[1] if len(sys.argv) > 1 else "informe"
DESDE = sys.argv[2] if len(sys.argv) > 2 else "earliest"

consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": GRUPO,
    "auto.offset.reset": DESDE,
})


def asignadas(consumidor, particiones):
    print("Me tocan las particiones", sorted(p.partition for p in particiones))


consumidor.subscribe(["pedidos"], on_assign=asignadas)

canales = Counter()
nuevos, vacios = 0, 0
try:
    while True:
        mensaje = consumidor.poll(1.0)
        if mensaje is None:                    # en un segundo no ha llegado nada
            if consumidor.assignment():
                vacios += 1
                if vacios == 5:
                    print(f"Al día: {nuevos} pedidos leídos | {dict(canales)}")
        elif mensaje.error():                  # el cliente avisa de un problema
            print("Error:", mensaje.error())
        else:                                  # ha llegado un pedido
            vacios = 0
            nuevos += 1
            canales[json.loads(mensaje.value())["canal"]] += 1
except KeyboardInterrupt:
    print("Paro")
finally:
    consumidor.close()
    print("Cerrado")
