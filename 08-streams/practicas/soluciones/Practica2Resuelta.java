package soluciones;

/*
 * Práctica 2 · Avisar una sola vez cuando un cliente llega a 500
 *
 * "pedidos" lleva como clave el cliente y como valor {"total": N} (euros enteros). Completa
 * topologia(): cuando el acumulado de un cliente pasa de menos de 500 a 500 o más, escribe en
 * "vip" la clave del cliente con ese acumulado como texto. Ni antes ni después.
 *
 * Ojo con la caché de registros: en un clúster puede juntar varias actualizaciones del mismo
 * cliente y saltarse justo la que cruza, así que desactívala en esa agregación.
 * TopologyTestDriver no la reproduce y la comprobación no lo detecta.
 *
 * Ejecuta:  cd 08-streams/practicas && mvn -q compile exec:exec -Dmain=soluciones.Practica2Resuelta
 */
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.List;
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
import tools.jackson.databind.json.JsonMapper;
import org.apache.kafka.streams.kstream.Materialized;

public class Practica2Resuelta {

    static final JsonMapper JSON = new JsonMapper();

    static Topology topologia() {
        var builder = new StreamsBuilder();
        builder.<String, String>stream("pedidos")
                .groupByKey()
                // El valor guarda "anterior;actual" para ver cuándo se cruza el umbral
                .aggregate(() -> "0;0", (cliente, pedido, acumulado) -> {
                    long anterior = Long.parseLong(acumulado.split(";")[1]);
                    return anterior + ";" + (anterior + JSON.readTree(pedido).get("total").asLong());
                }, Materialized.<String, String, org.apache.kafka.streams.state.KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>with(
                        Serdes.String(), Serdes.String()).withCachingDisabled())
                .toStream()
                .filter((cliente, v) -> Long.parseLong(v.split(";")[0]) < 500 && Long.parseLong(v.split(";")[1]) >= 500)
                .mapValues(v -> v.split(";")[1])
                .to("vip");
        return builder.build();
    }

    static void comprobar() {
        try (var motor = motor(topologia())) {
            var pedidos = entrada(motor, "pedidos");
            var vip = salida(motor, "vip");
            for (int total : new int[] {200, 200}) {
                pedidos.pipeInput("7", "{\"total\": " + total + "}");
            }
            afirmar(vip.isEmpty(), "con 400 todavía no hay aviso");
            pedidos.pipeInput("7", "{\"total\": 150}");
            afirmar(vip.readKeyValuesToList().equals(List.of(new KeyValue<>("7", "550"))), "al llegar a 550 sale 550");
            pedidos.pipeInput("7", "{\"total\": 100}");
            afirmar(vip.isEmpty(), "el aviso sale una sola vez");
            pedidos.pipeInput("8", "{\"total\": 500}");
            pedidos.pipeInput("9", "{\"total\": 499}");
            var avisos = vip.readKeyValuesToList();
            afirmar(avisos.equals(List.of(new KeyValue<>("8", "500"))), "500 justos cuentan y 499 no: " + avisos);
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
