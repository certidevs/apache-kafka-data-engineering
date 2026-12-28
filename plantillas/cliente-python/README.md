# Cliente con reintentos y topic de errores

`cliente.py` es un consumidor que confirma después de procesar, reintenta con esperas crecientes y
aparta lo que no puede procesar en otro topic. Cambia `procesar_ejemplo()` por tu trabajo.

```bash
TOPIC=pedidos GRUPO=mi-grupo uv run python plantillas/cliente-python/cliente.py
uv run pytest plantillas/cliente-python
```

Variables: `BOOTSTRAP_SERVERS`, `TOPIC`, `GRUPO` y `TOPIC_ERRORES`.
