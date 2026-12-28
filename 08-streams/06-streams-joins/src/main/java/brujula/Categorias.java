package brujula;

import java.util.Properties;
import java.util.Scanner;
import java.util.TreeMap;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.QueryableStoreTypes;

public class Categorias {

    public static void main(String[] args) {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-categorias");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "estado");

        var builder = new StreamsBuilder();
        KTable<String, String> productos = builder.table("productos", Materialized.as("catalogo"));
        KStream<String, String> lineas = builder.stream("lineas");
        lineas.leftJoin(productos, (linea, categoria) ->
                        categoria == null ? "sin categoría" : categoria)
                .groupBy((producto, categoria) -> categoria, Grouped.as("por-categoria"))
                .count(Materialized.as("lineas-por-categoria"));

        var streams = new KafkaStreams(builder.build(), props);
        streams.setStateListener((nuevo, anterior) -> {
            if (nuevo == KafkaStreams.State.RUNNING) {
                System.out.println("En marcha: Intro para ver las líneas por categoría");
            }
        });
        streams.start();

        var teclado = new Scanner(System.in);
        while (teclado.hasNextLine() && !teclado.nextLine().equals("salir")) {
            var almacen = streams.store(StoreQueryParameters.fromNameAndType(
                    "lineas-por-categoria", QueryableStoreTypes.<String, Long>keyValueStore()));
            var porNombre = new TreeMap<String, Long>();
            try (var filas = almacen.all()) {
                filas.forEachRemaining(f -> porNombre.put(f.key, f.value));
            }
            porNombre.forEach((categoria, cuantas) -> System.out.println(categoria + " " + cuantas));
        }
        streams.close();
    }
}
