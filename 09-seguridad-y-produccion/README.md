# Seguridad y producción

| Carpeta | Qué hay |
|---|---|
| [`01-ssl-sasl-autenticacion`](01-ssl-sasl-autenticacion/) | **Autenticación con SSL/TLS y SASL.** Un broker con TLS y SCRAM: certificados propios, clientes que fallan por cada motivo y cambio de clave en caliente. |
| [`02-acls-autorizacion`](02-acls-autorizacion/) | **Autorización con ACLs.** Activa el autorizador y da a cada usuario lo justo: permisos, grupos, prefijos y reglas por subred. |
| [`03-monitorizacion-prometheus`](03-monitorizacion-prometheus/) | **Monitorización con Prometheus y Grafana.** Tres brokers con el agente JMX, `kafka-exporter`, Prometheus con una alerta y un panel de Grafana. |
| [`04-operaciones-rendimiento`](04-operaciones-rendimiento/) | **Operaciones del clúster y rendimiento.** Añade un broker, mueve réplicas con un límite de ancho de banda, cambia particiones y pon cuotas. |
| [`05-actualizar-version`](05-actualizar-version/) | **Actualizar Kafka.** Actualiza un clúster de tres nodos uno a uno, con un productor escribiendo, y comprueba que no se pierde nada. |
| [`06-mirrormaker`](06-mirrormaker/) | **Copiar a otro clúster.** MirrorMaker 2 copia un topic y los offsets de un grupo a otro clúster; luego se cae el primero. |
| [`07-tiered-storage`](07-tiered-storage/) | **Tiered storage en Apache Kafka.** Los segmentos viejos salen a un almacén aparte y se siguen leyendo igual; calcula el disco que ahorras. |

Además:

- [Prácticas](practicas/) con sus soluciones.
- [Chuleta](chuleta.md) de órdenes y ajustes.
