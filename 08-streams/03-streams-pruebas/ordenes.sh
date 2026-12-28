#!/usr/bin/env bash
# Órdenes de la lección, en su orden. Cópialas bloque a bloque en una terminal
# abierta en esta carpeta. Si ejecutas el fichero entero, Ctrl+C corta solo la
# orden en curso y pasa a la siguiente.
trap ':' INT

# Necesita Maven y un JDK reciente: la versión mínima está en pom.xml (sin Docker)

# === La prueba ===
mvn test

# === Lo que comprueban ===
# Prueba el caso que detiene la topología
mvn test "-Dtest=EntregadosTest#unJsonCortadoDetieneLaTopologia" 2>&1 | grep -E "ERROR|Exception:|Tests run"
