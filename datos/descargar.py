"""Descarga los datos de Brújula, la tienda de ejemplo del curso, y los deja en datos/.

Uso:  uv run python datos/descargar.py [--forzar]

Los copia también en la carpeta datos/ de las lecciones que los leen desde tu equipo.
Los datos son inventados y no se suben al repositorio.
"""
import shutil
import sys
import tempfile
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

URL = "https://files.certidevs.com/downloads/824a4b6392b70ddc/brujula-kafka.zip"
FICHEROS = ("pedidos.txt", "pedidos-rotos.txt", "pedidos.csv", "lineas_pedido.csv", "productos.csv")
DATOS = Path(__file__).resolve().parent
RAIZ = DATOS.parent


def descargar() -> None:
    """Baja el ZIP a una carpeta temporal y deja sus CSV y TXT en datos/."""
    with tempfile.TemporaryDirectory() as temporal:
        comprimido = Path(temporal) / "brujula-kafka.zip"
        peticion = urllib.request.Request(URL, headers={"User-Agent": "descargar-datos"})
        print(f"Descargando {URL}")
        with urllib.request.urlopen(peticion, timeout=60) as respuesta, comprimido.open("wb") as salida:
            shutil.copyfileobj(respuesta, salida)
        with zipfile.ZipFile(comprimido) as zip_:
            # Primero todos a la carpeta temporal, para no dejar datos a medias
            for nombre in FICHEROS:
                with zip_.open(f"brujula-kafka/datos/{nombre}") as origen:
                    with (Path(temporal) / nombre).open("wb") as salida:
                        shutil.copyfileobj(origen, salida)
        for nombre in FICHEROS:
            shutil.move(Path(temporal) / nombre, DATOS / nombre)


def repartir() -> int:
    """Copia los datos a cada lección que tiene carpeta datos/. Devuelve cuántas son."""
    carpetas = sorted(marca.parent for marca in RAIZ.glob("*/*/datos/.gitignore"))
    for carpeta in carpetas:
        for nombre in FICHEROS:
            shutil.copyfile(DATOS / nombre, carpeta / nombre)
    return len(carpetas)


def main() -> None:
    faltan = [nombre for nombre in FICHEROS if not (DATOS / nombre).is_file()]
    if faltan or "--forzar" in sys.argv:
        try:
            descargar()
        except (urllib.error.URLError, TimeoutError) as error:
            sys.exit(f"No se ha podido descargar: {error}. Comprueba la conexión y vuelve a probar.")
        except (zipfile.BadZipFile, KeyError) as error:
            sys.exit(f"El fichero descargado no es el esperado: {error}")
    else:
        print("Los datos ya estaban descargados (con --forzar se bajan otra vez).")
    print(f"Listo: {len(FICHEROS)} ficheros en datos/, copiados también a {repartir()} lecciones.")


if __name__ == "__main__":
    main()
