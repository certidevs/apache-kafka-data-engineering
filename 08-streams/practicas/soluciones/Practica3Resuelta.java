package soluciones;

/*
 * Práctica 3 · Poner nombre y precio a las líneas
 *
 * "productos" lleva como clave el producto y como valor {"nombre": "...", "precio": N}.
 * "lineas" lleva como clave el pedido y como valor {"producto_id": "...", "unidades": N}.
 * Completa topologia():
 *
 * - Escribe en "detalle", con la clave del pedido, "<unidades> x <nombre> = <importe>".
 * - Si el producto no está en el catálogo, escribe la línea sin cambios en
 *   "lineas-sin-producto".
 * - El catálogo se lee como GlobalKTable: así las líneas no necesitan la misma clave.
 *
 * Ejecuta:  cd 08-streams/practicas && mvn -q compile exec:exec -Dmain=soluciones.Practica3Resuelta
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
import org.apache.kafka.streams.kstream.Branched;

public class Practica3Resuelta {

    static final JsonMapper JSON = new JsonMapper();

    static Topology topologia() {
        var builder = new StreamsBuilder();
        var productos = builder.<String, String>globalTable("productos");
        builder.<String, String>stream("lineas")
                .leftJoin(productos,
                        (pedido, linea) -> JSON.readTree(linea).get("producto_id").asString(),
                        (linea, producto) -> new String[] {linea, producto})
                .split()
                .branch((pedido, par) -> par[1] == null,
                        Branched.withConsumer(sin -> sin.mapValues(par -> par[0]).to("lineas-sin-producto")))
                .defaultBranch(Branched.withConsumer(con -> con.mapValues(par -> {
                    var linea = JSON.readTree(par[0]);
                    var producto = JSON.readTree(par[1]);
                    long unidades = linea.get("unidades").asLong();
                    return unidades + " x " + producto.get("nombre").asString() + " = "
                            + unidades * producto.get("precio").asLong();
                }).to("detalle")));
        return builder.build();
    }

    static String producto(String nombre, int precio) {
        return "{\"nombre\": \"" + nombre + "\", \"precio\": " + precio + "}";
    }

    static String linea(String producto, int unidades) {
        return "{\"producto_id\": \"" + producto + "\", \"unidades\": " + unidades + "}";
    }

    static void comprobar() {
        try (var motor = motor(topologia())) {
            var productos = entrada(motor, "productos");
            var lineas = entrada(motor, "lineas");
            var detalle = salida(motor, "detalle");
            var huerfanas = salida(motor, "lineas-sin-producto");
            productos.pipeInput("P1", producto("Silla", 45));
            productos.pipeInput("P2", producto("Mesa", 120));
            lineas.pipeInput("1001", linea("P1", 2));
            lineas.pipeInput("1001", linea("P2", 1));
            lineas.pipeInput("1002", linea("P9", 3));
            productos.pipeInput("P1", producto("Silla", 50));
            lineas.pipeInput("1003", linea("P1", 1));

            var con = detalle.readKeyValuesToList();
            afirmar(con.equals(List.of(new KeyValue<>("1001", "2 x Silla = 90"), new KeyValue<>("1001", "1 x Mesa = 120"),
                    new KeyValue<>("1003", "1 x Silla = 50"))), "detalle: " + con);
            var sin = huerfanas.readKeyValuesToList();
            afirmar(sin.equals(List.of(new KeyValue<>("1002", linea("P9", 3)))), "sin producto: " + sin);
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
