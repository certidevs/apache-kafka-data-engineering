from confluent_kafka.schema_registry import SchemaRegistryError

from cambios import cambiado, esquema, registro


def cupon_obligatorio(lista, campos):
    lista.append({"name": "cupon", "type": ["null", "string"]})


for nivel in ["BACKWARD_TRANSITIVE", "BACKWARD"]:
    registro.set_compatibility("pedidos-value", nivel)
    try:
        registro.register_schema("pedidos-value", esquema(cambiado(cupon_obligatorio)))
        print(f"{nivel}: registrado, versiones {registro.get_versions('pedidos-value')}")
    except SchemaRegistryError as error:
        print(f"{nivel}: código {error.error_code}")
        antigua = error.error_message.split("{oldSchemaVersion: ")[1].split("}")[0]
        print("  choca con la versión", antigua)
