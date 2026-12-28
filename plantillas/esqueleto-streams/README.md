# Esqueleto de aplicación de Kafka Streams

Lee un topic, revisa cada registro, lo transforma y lo escribe en otro. Lo que no se puede leer o
procesar va a un topic de errores con el motivo en las cabeceras. Cambia `Topologia.revisar()`.

```bash
mvn -q test
mvn -q compile exec:exec            # con el broker en localhost:9092
```

Variables: `BOOTSTRAP_SERVERS`, `APLICACION`, `TOPIC_ENTRADA`, `TOPIC_SALIDA`, `TOPIC_ERRORES`,
`GARANTIA` (`at_least_once` o `exactly_once_v2`), `HILOS` y `DIRECTORIO_ESTADO`.
