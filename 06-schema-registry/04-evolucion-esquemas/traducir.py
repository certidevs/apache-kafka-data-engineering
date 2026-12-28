from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from cambios import CAMBIOS, cambiado, esquema, registro

deserializar = AvroDeserializer(registro)
serializar = AvroSerializer(registro, esquema(cambiado(CAMBIOS["importe"])))
viejo = SerializationContext("pedidos", MessageField.VALUE)
nuevo = SerializationContext("pedidos-v2", MessageField.VALUE)

direccion = {"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"}
consumidor = Consumer({**direccion, "group.id": "traductor", "auto.offset.reset": "earliest",
                       "enable.auto.commit": False})
productor = Producer(direccion)
consumidor.subscribe(["pedidos"])
fallos = []


def al_entregar(error, mensaje):
    if error:
        fallos.append(error)


copiados = 0
while (mensaje := consumidor.poll(10)) is not None:
    if mensaje.error():
        raise KafkaException(mensaje.error())
    pedido = deserializar(mensaje.value(), viejo)
    pedido["importe"] = pedido.pop("total")
    productor.produce("pedidos-v2", key=mensaje.key(), value=serializar(pedido, nuevo),
                      on_delivery=al_entregar)
    copiados += 1
productor.flush()
if copiados and not fallos:
    consumidor.commit(asynchronous=False)  # solo si Kafka ha aceptado todas las copias
consumidor.close()
if fallos:
    raise SystemExit(f"Copias sin entregar: {len(fallos)}. {fallos[0]}")
print(copiados, "pedidos copiados a pedidos-v2")
print("Subjects:", sorted(registro.get_subjects()))
