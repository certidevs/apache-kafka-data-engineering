#!/usr/bin/env bash
# Las soluciones de las prácticas tienen que pasar, y sus enunciados fallar con un mensaje claro.
# Uso, desde la raíz del repositorio:  bash .github/scripts/comprobar-practicas.sh python|java
set -u

fallos=0
salida=$(mktemp)
trap 'rm -f "$salida"' EXIT

mal() {
  echo "MAL: $1"
  tail -n 5 "$salida"
  fallos=$((fallos + 1))
}

case "${1:-}" in
  python)
    for enunciado in */practicas/practica_*.py; do
      carpeta=$(dirname "$enunciado")
      nombre=$(basename "$enunciado" .py)
      uv run python "$carpeta/soluciones/${nombre}_resuelta.py" > "$salida" 2>&1 || mal "la solución de $enunciado falla"
      if uv run python "$enunciado" > "$salida" 2>&1; then
        mal "$enunciado pasa sin resolver"
      elif ! grep -qE '^(Sin resolver|No pasa):' "$salida"; then
        mal "$enunciado falla sin un mensaje claro"
      fi
    done
    ;;
  java)
    for carpeta in */practicas; do
      [ -f "$carpeta/pom.xml" ] || continue
      mvn -q -B -f "$carpeta/pom.xml" compile > "$salida" 2>&1 || { mal "$carpeta no compila"; continue; }
      for fuente in "$carpeta"/Practica*.java; do
        clase=$(basename "$fuente" .java)
        mvn -q -B -f "$carpeta/pom.xml" exec:exec -Dmain="soluciones.${clase}Resuelta" > "$salida" 2>&1 ||
          mal "la solución de $fuente falla"
        if mvn -q -B -f "$carpeta/pom.xml" exec:exec -Dmain="$clase" > "$salida" 2>&1; then
          mal "$fuente pasa sin resolver"
        elif ! grep -qE '^(Sin resolver|No pasa):' "$salida"; then
          mal "$fuente falla sin un mensaje claro"
        fi
      done
    done
    ;;
  *)
    echo "Uso: $0 python|java" >&2
    exit 2
    ;;
esac

echo "Prácticas con fallos: $fallos"
[ "$fallos" -eq 0 ]
