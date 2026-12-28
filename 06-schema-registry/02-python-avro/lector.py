from zoneinfo import ZoneInfo

from confluent_kafka import Consumer, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import (
    MessageField, SerializationContext, SerializationError)

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
deserializar = AvroDeserializer(registro)
contexto = SerializationContext("pedidos", MessageField.VALUE)
consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "almacen",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumidor.subscribe(["pedidos"])

leidos = fallidos = 0
while (mensaje := consumidor.poll(10)) is not None:
    if mensaje.error():
        raise KafkaException(mensaje.error())
    try:
        pedido = deserializar(mensaje.value(), contexto)
    except SerializationError as error:
        print(f"Partición {mensaje.partition()}, offset {mensaje.offset()}: {error}")
        fallidos += 1
        continue
    if leidos < 2:
        fecha = pedido["fecha"].astimezone(ZoneInfo("Europe/Madrid"))
        print(pedido["pedido_id"], fecha, repr(pedido["total"]), pedido["canal"])
    leidos += 1
consumidor.close()
print(f"Leídos: {leidos}. Fallidos: {fallidos}")
