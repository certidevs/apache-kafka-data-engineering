package soluciones;

/*
 * Práctica 1 · Separar los pedidos grandes
 *
 * El topic "pedidos" trae pedidos en JSON con clave el cliente. Completa topologia():
 *
 * - Los pedidos con estado "Cancelado" se descartan.
 * - Los de 100 o más van a "pedidos-grandes"; el resto, a "pedidos-normales".
 * - La clave y el valor no cambian.
 *
 * No necesitas Kafka: TopologyTestDriver ejecuta la topología en memoria.
 * Ejecuta:  cd 08-streams/practicas && mvn -q compile exec:exec -Dmain=soluciones.Practica1Resuelta
 */
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Branched;
import tools.jackson.databind.json.JsonMapper;

public class Practica1Resuelta {

    static final JsonMapper JSON = new JsonMapper();

    static Topology topologia() {
        var builder = new StreamsBuilder();
        builder.<String, String>stream("pedidos")
                .filter((cliente, pedido) -> !JSON.readTree(pedido).get("estado").asString().equals("Cancelado"))
                .split()
                .branch((cliente, pedido) -> JSON.readTree(pedido).get("total").asDouble() >= 100,
                        Branched.withConsumer(grandes -> grandes.to("pedidos-grandes")))
                .defaultBranch(Branched.withConsumer(normales -> normales.to("pedidos-normales")));
        return builder.build();
    }

    static String pedido(int numero, double total, String estado) {
        return "{\"pedido_id\": " + numero + ", \"total\": " + total + ", \"estado\": \"" + estado + "\"}";
    }

    static void comprobar() {
        try (var motor = motor(topologia())) {
            var pedidos = entrada(motor, "pedidos");
            var grandes = salida(motor, "pedidos-grandes");
            var normales = salida(motor, "pedidos-normales");
            pedidos.pipeInput("7", pedido(1, 250, "Pagado"));
            pedidos.pipeInput("8", pedido(2, 12.5, "Pagado"));
            pedidos.pipeInput("9", pedido(3, 900, "Cancelado"));
            pedidos.pipeInput("7", pedido(4, 100, "Entregado"));
            pedidos.pipeInput("8", pedido(5, 99.99, "Enviado"));

            var g = grandes.readKeyValuesToList();
            var n = normales.readKeyValuesToList();
            afirmar(g.equals(java.util.List.of(new KeyValue<>("7", pedido(1, 250, "Pagado")),
                    new KeyValue<>("7", pedido(4, 100, "Entregado")))), "grandes: " + g);
            afirmar(n.equals(java.util.List.of(new KeyValue<>("8", pedido(2, 12.5, "Pagado")),
                    new KeyValue<>("8", pedido(5, 99.99, "Enviado")))), "normales: " + n);
        }
    }

    static TopologyTestDriver motor(Topology topologia) {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "practica");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        try {
            props.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("practica").toString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new TopologyTestDriver(topologia, props);
    }

    static TestInputTopic<String, String> entrada(TopologyTestDriver motor, String topic) {
        return motor.createInputTopic(topic, new StringSerializer(), new StringSerializer());
    }

    static TestOutputTopic<String, String> salida(TopologyTestDriver motor, String topic) {
        return motor.createOutputTopic(topic, new StringDeserializer(), new StringDeserializer());
    }

    public static void main(String[] args) {
        try {
            comprobar();
        } catch (UnsupportedOperationException e) {
            System.out.println("Sin resolver: " + e.getMessage());
            System.exit(1);
        } catch (AssertionError | RuntimeException e) {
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
