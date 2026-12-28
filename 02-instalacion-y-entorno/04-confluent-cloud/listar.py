import sys

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

config = {}
with open(sys.argv[1], encoding="utf-8") as fichero:
    for linea in fichero:
        if "=" in linea and not linea.startswith("#"):
            clave, valor = linea.strip().split("=", 1)
            config[clave] = valor

try:
    cluster = AdminClient(config).list_topics(timeout=10)
    for broker in cluster.brokers.values():
        print("Broker:", broker.host)
    for topic in sorted(cluster.topics):
        print("Topic:", topic)
except KafkaException as error:
    print("No se puede conectar:", error.args[0].str())
