package brujula;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.stream.Collectors;
import tools.jackson.databind.json.JsonMapper;

public class Recuento {

    public static void main(String[] args) throws IOException {
        var json = new JsonMapper();
        var todos = Files.readAllLines(Path.of("datos/pedidos.txt")).stream()
                .map(l -> json.readTree(l.split("\\|", 2)[1]).get("pedido_id").asString())
                .collect(Collectors.toSet());

        System.out.println("modo     cargados  repetidos  perdidos");
        for (var modo : List.of("auto", "antes", "despues")) {
            var hechos = Files.readAllLines(Path.of("hechos-" + modo + ".txt"));
            var distintos = new HashSet<>(hechos);
            long perdidos = todos.stream().filter(p -> !distintos.contains(p)).count();
            System.out.printf("%-8s %8d %10d %9d%n",
                    modo, hechos.size(), hechos.size() - distintos.size(), perdidos);
        }
    }
}
