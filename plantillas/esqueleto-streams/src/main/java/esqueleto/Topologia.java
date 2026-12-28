package esqueleto;

import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** Lee un topic, comprueba cada registro, lo transforma y lo escribe en otro. */
final class Topologia {

    private static final JsonMapper JSON = new JsonMapper();

    private Topologia() {
    }

    static Topology de(Configuracion configuracion) {
        var builder = new StreamsBuilder();
        builder.<String, String>stream(configuracion.entrada())
                .filter((clave, valor) -> valor != null)       // los borrados no se revisan
                .mapValues(Topologia::revisar)
                .to(configuracion.salida());
        return builder.build();
    }

    /** Cambia esto por tu trabajo. Lanza una excepción con lo que deba ir al topic de errores. */
    static String revisar(String valor) {
        if (!(JSON.readTree(valor) instanceof ObjectNode pedido)) {
            throw new IllegalArgumentException("no es un objeto JSON");
        }
        if (!pedido.has("pedido_id")) {
            throw new IllegalArgumentException("falta pedido_id");
        }
        var total = pedido.get("total");
        if (total == null || !total.isNumber() || total.asDouble() < 0) {
            throw new IllegalArgumentException("el total tiene que ser un número no negativo");
        }
        return JSON.writeValueAsString(pedido.put("revisado", true));
    }
}
