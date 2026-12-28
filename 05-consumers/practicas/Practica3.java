/*
 * Práctica 3 · Cuántas particiones cambian de manos
 *
 * 1. rango(): como RangeAssignor con un solo topic. Los miembros, por orden alfabético, reciben
 *    tramos seguidos; si no sale exacto, los primeros se llevan una partición más.
 * 2. movidas(): cuántas particiones de `antes` tienen en `despues` un dueño distinto.
 * 3. conMemoria(): un reparto que mueve lo menos posible. Cada miembro que sigue conserva las
 *    suyas; las que quedan sin dueño van una a una al que menos tenga (en empate, el primero por
 *    orden alfabético). Después, mientras entre el que más y el que menos tenga haya más de una
 *    de diferencia, pasa la partición de número más alto del primero al segundo.
 *
 * No necesitas Kafka. Ejecuta:  cd 05-consumers/practicas && mvn -q compile exec:exec -Dmain=Practica3
 */
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public class Practica3 {

    static Map<String, List<Integer>> rango(List<String> miembros, int particiones) {
        throw new UnsupportedOperationException("completa rango()");
    }

    static int movidas(Map<String, List<Integer>> antes, Map<String, List<Integer>> despues) {
        throw new UnsupportedOperationException("completa movidas()");
    }

    static Map<String, List<Integer>> conMemoria(Map<String, List<Integer>> antes, List<String> miembros,
                                                 int particiones) {
        throw new UnsupportedOperationException("completa conMemoria()");
    }

    static Map<String, List<Integer>> ordenado(Map<String, List<Integer>> reparto) {
        var copia = new TreeMap<String, List<Integer>>();
        reparto.forEach((miembro, suyas) -> copia.put(miembro, suyas.stream().sorted().toList()));
        return copia;
    }

    static void comprobar() {
        var cuatro = rango(List.of("d", "a", "c", "b"), 6);
        afirmar(ordenado(cuatro).equals(Map.of("a", List.of(0, 1), "b", List.of(2, 3), "c", List.of(4), "d", List.of(5))),
                "rango() con 4 miembros y 6 particiones da " + ordenado(cuatro));
        afirmar(ordenado(rango(List.of("a", "b", "c"), 2)).equals(Map.of("a", List.of(0), "b", List.of(1), "c", List.of())),
                "con menos particiones que miembros, alguno se queda sin ninguna");

        var sinA = rango(List.of("b", "c", "d"), 6);
        afirmar(movidas(cuatro, cuatro) == 0, "sin cambios no se mueve nada");
        afirmar(movidas(cuatro, sinA) == 5, "si se va a, rango() mueve 5 particiones, no " + movidas(cuatro, sinA));

        var memoria = conMemoria(cuatro, List.of("b", "c", "d"), 6);
        afirmar(memoria.values().stream().allMatch(s -> s.size() == 2), "cada uno acaba con 2: " + memoria);
        afirmar(movidas(cuatro, memoria) == 2, "solo se mueven las 2 de a, no " + movidas(cuatro, memoria));
        afirmar(ordenado(memoria).get("c").equals(List.of(0, 4)), "la partición 0 va a c: " + memoria);

        var tres = rango(List.of("a", "b", "c"), 6);
        var conD = conMemoria(tres, List.of("a", "b", "c", "d"), 6);
        afirmar(movidas(tres, conD) == 1, "cuando llega d solo se mueve una partición: " + conD);
        afirmar(ordenado(conD).get("d").equals(List.of(1)), "d recibe la 1: " + conD);
        afirmar(conD.values().stream().mapToInt(List::size).sum() == 6, "no sobra ni falta ninguna partición");
    }

    public static void main(String[] args) {
        try {
            comprobar();
        } catch (UnsupportedOperationException e) {
            System.out.println("Sin resolver: " + e.getMessage());
            System.exit(1);
        } catch (AssertionError | NullPointerException e) {
            System.out.println("No pasa: " + e.getMessage());
            System.exit(1);
        }
        System.out.println("Práctica superada");
    }

    static void afirmar(boolean condicion, String mensaje) {
        if (!condicion) {
            throw new AssertionError(mensaje);
        }
    }
}
