import sys

from confluent_kafka import Consumer, TopicPartition

consumidor = Consumer({"bootstrap.servers": "localhost:9092",
                       "broker.address.family": "v4", "group.id": "vigilante"})
primero, siguiente = consumidor.get_watermark_offsets(TopicPartition("pedidos.dlq", 0))
consumidor.close()

apartados = siguiente - primero
print(f"Mensajes en pedidos.dlq: {apartados}")
if apartados:
    sys.exit("AVISO: hay pedidos apartados que revisar")
