from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

registro = SchemaRegistryClient({"url": "http://localhost:8081"})
deserializar = AvroDeserializer(registro)
contexto = SerializationContext("pedidos", MessageField.VALUE)
consumidor = Consumer({"bootstrap.servers": "localhost:9092", "broker.address.family": "v4",
                       "group.id": "python", "auto.offset.reset": "earliest",
                       "enable.auto.commit": False})
consumidor.subscribe(["pedidos"])
while (mensaje := consumidor.poll(1)) is None:
    pass
pedido = deserializar(mensaje.value(), contexto)
print(pedido["pedido_id"], repr(pedido["total"]), pedido["fecha"])
consumidor.close()
