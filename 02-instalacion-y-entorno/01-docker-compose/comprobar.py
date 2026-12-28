from confluent_kafka import Consumer, KafkaException, TopicPartition

kafka = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "comprobacion",
                  "broker.address.family": "v4"})
try:
    total = 0
    for particion in range(3):
        primero, siguiente = kafka.get_watermark_offsets(
            TopicPartition("pedidos", particion), timeout=3)
        total += siguiente - primero
    print("Pedidos en el topic:", total)
except KafkaException as error:
    print("No se puede leer:", error.args[0].str())
finally:
    kafka.close()
