from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

import pedido_pb2

leer = ProtobufDeserializer(pedido_pb2.Pedido)
consumidor = Consumer({"bootstrap.servers": "localhost:9092", "broker.address.family": "v4",
                       "group.id": "leer-proto", "enable.auto.commit": False})
consumidor.assign([TopicPartition("pedidos-proto", 0, 0)])
while (mensaje := consumidor.poll(1)) is None:
    pass
pedido = leer(mensaje.value(), SerializationContext("pedidos-proto", MessageField.VALUE))
print("pedido", pedido.pedido_id, "total", repr(pedido.total))
consumidor.close()
