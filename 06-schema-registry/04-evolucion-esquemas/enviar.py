import sys

from confluent_kafka.schema_registry import SchemaRegistryError

from cambios import CAMBIOS, cambiado, esquema, registro

for nombre in sys.argv[1:]:
    try:
        nuevo = esquema(cambiado(CAMBIOS[nombre]))
        numero = registro.register_schema("pedidos-value", nuevo)
        versiones = registro.get_versions("pedidos-value")
        print(f"{nombre}: registrado, identificador {numero}, versiones {versiones}")
    except SchemaRegistryError as error:
        print(f"{nombre}: HTTP {error.http_status_code}, código {error.error_code}")
        print(error.error_message.split(", {oldSchemaVersion")[0])
