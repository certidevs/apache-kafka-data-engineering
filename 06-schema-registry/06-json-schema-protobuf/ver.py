from confluent_kafka import Consumer, TopicPartition

consumidor = Consumer({"bootstrap.servers": "localhost:9092", "broker.address.family": "v4",
                       "group.id": "mirar", "enable.auto.commit": False})
for formato in ("avro", "json", "proto"):
    consumidor.assign([TopicPartition(f"pedidos-{formato}", 0, 0)])
    while (mensaje := consumidor.poll(1)) is None:
        pass
    print(f"{formato:<6}{mensaje.value()[:32]!r}")
consumidor.close()
