# Apache Kafka: código, datos y prácticas

Material de trabajo del [curso de Apache Kafka](https://campus.certidevs.com/catalogo/cursos/certificado-completo-apache-kafka)
de CertiDevs, con el código de sus 48 lecciones.

Aquí está el material de trabajo del curso: el código completo de cada lección, ejecutable
con los datos de Brújula (una tienda inventada), chuletas, plantillas y prácticas nuevas.
**No sustituye al curso**: las explicaciones, las capturas, los diagramas y los retos
evaluables están en el campus.

## Cómo empezar

Necesitas:

- [Docker](https://docs.docker.com/get-started/get-docker/) con Docker Compose, para levantar Kafka.
- [uv](https://docs.astral.sh/uv/), que instala Python y las bibliotecas.
- Un JDK reciente y [Maven](https://maven.apache.org/), para las lecciones y prácticas en Java. Cada `pom.xml` indica la versión mínima.

```bash
git clone https://github.com/certidevs/apache-kafka-data-engineering.git
cd apache-kafka-data-engineering
uv sync
uv run python datos/descargar.py
```

`descargar.py` baja los datos a `datos/` y los copia a las lecciones que los leen desde tu equipo.
Los datos no se suben al repositorio.

Después entra en la carpeta de una lección, mira su `README.md` y ejecuta las órdenes de
`ordenes.sh` bloque a bloque. Los laboratorios usan el puerto 9092 y algunos otros: detén uno
antes de arrancar el siguiente con `docker compose down -v`, que borra también sus datos.

Si un programa de Python escribe `Connect to ipv6#[::1]:9092 failed`, no es un fallo: el broker
de los laboratorios solo escucha en IPv4 y el cliente prueba también la otra dirección.

## Qué hay dentro

| Módulo | Lecciones | Carpeta |
|---|---:|---|
| 1. Fundamentos | 4 | [`01-fundamentos/`](01-fundamentos/) |
| 2. Instalación y entorno | 4 | [`02-instalacion-y-entorno/`](02-instalacion-y-entorno/) |
| 3. Kafka desde Python | 4 | [`03-python/`](03-python/) |
| 4. Producer API | 5 | [`04-producers/`](04-producers/) |
| 5. Consumer API | 6 | [`05-consumers/`](05-consumers/) |
| 6. Schema Registry | 6 | [`06-schema-registry/`](06-schema-registry/) |
| 7. Kafka Connect | 5 | [`07-connect/`](07-connect/) |
| 8. Kafka Streams | 7 | [`08-streams/`](08-streams/) |
| 9. Seguridad y producción | 7 | [`09-seguridad-y-produccion/`](09-seguridad-y-produccion/) |

### 1. Fundamentos

| Lección | Carpeta | Lleva |
|---|---|---|
| Introducción al event streaming | [`01-introduccion-event-streaming`](01-fundamentos/01-introduccion-event-streaming/) | Órdenes |
| Topics, particiones y offsets | [`02-topics-particiones-offsets`](01-fundamentos/02-topics-particiones-offsets/) | Órdenes |
| Arquitectura de brokers y controladores KRaft | [`03-arquitectura-brokers`](01-fundamentos/03-arquitectura-brokers/) | Órdenes |
| Replicación, confirmaciones y límites de durabilidad | [`04-replicacion-durabilidad`](01-fundamentos/04-replicacion-durabilidad/) | Órdenes |

### 2. Instalación y entorno

| Lección | Carpeta | Lleva |
|---|---|---|
| Usar y verificar el entorno Kafka preparado | [`01-docker-compose`](02-instalacion-y-entorno/01-docker-compose/) | Python |
| Herramientas CLI de Kafka | [`02-herramientas-cli`](02-instalacion-y-entorno/02-herramientas-cli/) | Órdenes |
| Instalación local de Apache Kafka | [`03-instalacion-local`](02-instalacion-y-entorno/03-instalacion-local/) | Órdenes |
| Confluent Cloud | [`04-confluent-cloud`](02-instalacion-y-entorno/04-confluent-cloud/) | Python |

### 3. Kafka desde Python

| Lección | Carpeta | Lleva |
|---|---|---|
| Enviar pedidos con Python | [`01-python-productor`](03-python/01-python-productor/) | Python |
| Leer pedidos con Python | [`02-python-consumidor`](03-python/02-python-consumidor/) | Python |
| Cargar en PostgreSQL sin duplicar | [`03-python-carga-sin-duplicados`](03-python/03-python-carga-sin-duplicados/) | Python |
| Apartar los pedidos que fallan | [`04-python-errores-dlq`](03-python/04-python-errores-dlq/) | Python |

### 4. Producer API

| Lección | Carpeta | Lleva |
|---|---|---|
| Producer API en Java | [`01-producer-api-basico`](04-producers/01-producer-api-basico/) | Java |
| Serialización de datos | [`02-serializacion`](04-producers/02-serializacion/) | Java y Python |
| Estrategias de particionado | [`03-particionado-estrategias`](04-producers/03-particionado-estrategias/) | Java y Python |
| Acks, idempotencia y transacciones | [`04-acks-idempotencia`](04-producers/04-acks-idempotencia/) | Java |
| Batching y compresión | [`05-batching-compresion`](04-producers/05-batching-compresion/) | Órdenes |

### 5. Consumer API

| Lección | Carpeta | Lleva |
|---|---|---|
| Consumer API en Java | [`01-consumer-api-basico`](05-consumers/01-consumer-api-basico/) | Java |
| Consumer groups | [`02-consumer-groups`](05-consumers/02-consumer-groups/) | Java |
| Offsets, commits y recuperación del consumidor | [`03-offsets-commit`](05-consumers/03-offsets-commit/) | Java |
| Rebalanceo y estrategias de asignación | [`04-rebalanceo-estrategias`](05-consumers/04-rebalanceo-estrategias/) | Java |
| Transacciones y exactly-once | [`05-transacciones-exactly-once`](05-consumers/05-transacciones-exactly-once/) | Java |
| Repartir tareas con share groups | [`06-share-groups`](05-consumers/06-share-groups/) | Java |

### 6. Schema Registry

| Lección | Carpeta | Lleva |
|---|---|---|
| Introducción a Schema Registry | [`01-schema-registry-introduccion`](06-schema-registry/01-schema-registry-introduccion/) | Python |
| Avro desde Python | [`02-python-avro`](06-schema-registry/02-python-avro/) | Python |
| Serialización con Avro | [`03-avro-serializacion`](06-schema-registry/03-avro-serializacion/) | Java y Python |
| Evolución de esquemas | [`04-evolucion-esquemas`](06-schema-registry/04-evolucion-esquemas/) | Python |
| Contratos de eventos | [`05-contratos-eventos`](06-schema-registry/05-contratos-eventos/) | Java y Python |
| JSON Schema y Protobuf | [`06-json-schema-protobuf`](06-schema-registry/06-json-schema-protobuf/) | Python |

### 7. Kafka Connect

| Lección | Carpeta | Lleva |
|---|---|---|
| Introducción a Kafka Connect | [`01-connect-introduccion`](07-connect/01-connect-introduccion/) | Órdenes |
| Conectores source y Debezium CDC | [`02-connect-source-debezium`](07-connect/02-connect-source-debezium/) | Python |
| Single Message Transforms (SMT) | [`03-connect-transforms`](07-connect/03-connect-transforms/) | Órdenes |
| Conectores sink | [`04-connect-sink`](07-connect/04-connect-sink/) | Órdenes |
| Cuando un conector falla | [`05-connect-errores-dlq`](07-connect/05-connect-errores-dlq/) | Python |

### 8. Kafka Streams

| Lección | Carpeta | Lleva |
|---|---|---|
| Introducción a Kafka Streams | [`01-streams-introduccion`](08-streams/01-streams-introduccion/) | Java |
| KStream y KTable | [`02-kstream-ktable`](08-streams/02-kstream-ktable/) | Java |
| Probar sin levantar Kafka | [`03-streams-pruebas`](08-streams/03-streams-pruebas/) | Java |
| Operaciones con estado | [`04-streams-stateful`](08-streams/04-streams-stateful/) | Java |
| Windowing en Kafka Streams | [`05-streams-windowing`](08-streams/05-streams-windowing/) | Java |
| Joins en Kafka Streams | [`06-streams-joins`](08-streams/06-streams-joins/) | Java |
| Errores en Kafka Streams | [`07-streams-errores`](08-streams/07-streams-errores/) | Java |

### 9. Seguridad y producción

| Lección | Carpeta | Lleva |
|---|---|---|
| Autenticación con SSL/TLS y SASL | [`01-ssl-sasl-autenticacion`](09-seguridad-y-produccion/01-ssl-sasl-autenticacion/) | Python |
| Autorización con ACLs | [`02-acls-autorizacion`](09-seguridad-y-produccion/02-acls-autorizacion/) | Órdenes |
| Monitorización con Prometheus y Grafana | [`03-monitorizacion-prometheus`](09-seguridad-y-produccion/03-monitorizacion-prometheus/) | Órdenes |
| Operaciones del clúster y rendimiento | [`04-operaciones-rendimiento`](09-seguridad-y-produccion/04-operaciones-rendimiento/) | Python |
| Actualizar Kafka | [`05-actualizar-version`](09-seguridad-y-produccion/05-actualizar-version/) | Python |
| Copiar a otro clúster | [`06-mirrormaker`](09-seguridad-y-produccion/06-mirrormaker/) | Python |
| Tiered storage en Apache Kafka | [`07-tiered-storage`](09-seguridad-y-produccion/07-tiered-storage/) | Python |

## Prácticas, chuletas y plantillas

Cada módulo tiene su carpeta `practicas/` con tres prácticas distintas de las de la lección: el
enunciado está al principio y las comprobaciones al final fallan hasta que la resuelves. La
solución está en `soluciones/`. Casi todos los módulos tienen además una `chuleta.md`.

| Plantilla | Para qué |
|---|---|
| [`plantillas/cliente-python/`](plantillas/cliente-python/) | Consumidor con reintentos, registro y topic de errores |
| [`plantillas/informe-grupo/`](plantillas/informe-grupo/) | Informe en Markdown del retraso de un grupo |
| [`plantillas/esqueleto-streams/`](plantillas/esqueleto-streams/) | Aplicación de Kafka Streams con sus pruebas |

Las pruebas de las plantillas no necesitan Kafka:

```bash
uv run --group comprobacion pytest
cd plantillas/esqueleto-streams && mvn -q test
```

## Costes

Ningún ejemplo ni prueba llama a una API de pago. Dos lecciones admiten servicios en la nube
opcionales, Confluent Cloud y un bucket de S3: solo si los usas puede haber cargos en tu cuenta,
así que borra lo que crees al terminar.

## Claves de ejemplo

Las contraseñas y los certificados de los laboratorios son de juguete: no los reutilices fuera
de tu equipo.

## Licencia

[MIT](LICENSE).
