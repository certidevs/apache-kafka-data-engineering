import json
import os
import re
import sys
import urllib.request

URL = os.environ.get("CONNECT_URL", "http://localhost:8083")

with urllib.request.urlopen(f"{URL}/connectors?expand=status", timeout=10) as respuesta:
    conectores = json.load(respuesta)

avisos = []
for nombre, datos in sorted(conectores.items()):
    estado = datos["status"]
    if estado["connector"]["state"] != "RUNNING" or not estado["tasks"]:
        avisos.append(f"{nombre}: conector {estado['connector']['state']} o sin tareas")
    for tarea in estado["tasks"]:
        if tarea["state"] != "RUNNING":
            causa = tarea.get("trace", "").split("Caused by: ")[-1].split("\n")[0]
            causa = re.sub(r"^([a-z]+\.)+", "", causa)  # sin el paquete de Java
            avisos.append(f"{nombre}: tarea {tarea['id']} {tarea['state']}. {causa[:70]}")

print("\n".join(avisos) or "Todo en marcha")
sys.exit(1 if avisos else 0)
