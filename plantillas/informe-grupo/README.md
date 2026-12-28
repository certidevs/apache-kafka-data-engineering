# Informe de un grupo de consumidores

`informe.py` pregunta a Kafka por dónde va un grupo y escribe en Markdown el retraso de cada
partición. Sale con código 1 si alguna supera el umbral, para usarlo en una tarea programada.

```bash
uv run python plantillas/informe-grupo/informe.py --grupo almacen --umbral 100 --salida informe.md
uv run pytest plantillas/informe-grupo
```
