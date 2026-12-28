import json
import sys
import urllib.request
from pathlib import Path

fallos = 0
for fichero in sorted(Path("esquemas").glob("*.avsc")):
    subject = fichero.stem
    cuerpo = json.dumps({"schema": fichero.read_text(encoding="utf-8")}).encode()
    peticion = urllib.request.Request(
        f"http://localhost:8081/compatibility/subjects/{subject}/versions?verbose=true",
        data=cuerpo,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urllib.request.urlopen(peticion) as respuesta:
        resultado = json.load(respuesta)
    if resultado["is_compatible"]:
        print("OK ", subject)
        continue
    fallos += 1
    print("MAL", subject)
    for mensaje in resultado["messages"]:
        if "description:" in mensaje:
            print("   ", mensaje.split('description:"')[1].split('"')[0])
sys.exit(1 if fallos else 0)
