# Chuleta de Avro y Schema Registry

## Tipos de Avro

| Quieres | Esquema |
|---|---|
| Entero y texto | `"int"`, `"long"`, `"string"`, `"boolean"`, `"double"` |
| Opcional | `["null", "string"]` con `"default": null` |
| Enumerado | `{"type": "enum", "name": "Canal", "symbols": ["Web", "App"]}` |
| Lista | `{"type": "array", "items": "int"}` |
| Mapa | `{"type": "map", "values": "string"}` |
| Registro anidado | `{"type": "record", "name": "Linea", "fields": [...]}` |
| Fecha y hora | `{"type": "long", "logicalType": "timestamp-millis"}` |
| Importe exacto | `{"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}` |
| Nombre anterior de un campo | `"aliases": ["total"]` |

## Compatibilidad

| Nivel | El esquema nuevo | Se actualiza primero |
|---|---|---|
| `BACKWARD` (predeterminado) | lee lo escrito con el anterior | los consumidores |
| `FORWARD` | se lee con el anterior | los productores |
| `FULL` | cumple las dos cosas | cualquiera |
| `*_TRANSITIVE` | lo mismo contra todas las versiones | según el nivel |
| `NONE` | no se comprueba | nadie está protegido |

## API REST (`localhost:8081`)

| Quieres | Petición |
|---|---|
| Ver los subjects | `GET /subjects` |
| Ver las versiones | `GET /subjects/pedidos-value/versions` |
| Ver la última | `GET /subjects/pedidos-value/versions/latest` |
| Registrar un esquema | `POST /subjects/pedidos-value/versions` |
| Probar la compatibilidad | `POST /compatibility/subjects/pedidos-value/versions/latest` |
| Cambiar el nivel de un subject | `PUT /config/pedidos-value` |
| Ver un esquema por su número | `GET /schemas/ids/1` |

## Cliente de Python

| Quieres | Código |
|---|---|
| Crear el cliente | `SchemaRegistryClient({"url": "http://localhost:8081"})` |
| Registrar | `registro.register_schema("pedidos-value", Schema(texto, "AVRO"))` |
| Probar un cambio sin registrar | `registro.test_compatibility("pedidos-value", esquema)` |
| Cambiar el nivel | `registro.set_compatibility("pedidos-value", "BACKWARD")` |
