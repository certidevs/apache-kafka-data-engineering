package brujula;

import java.io.IOException;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

public class Precios {

    public static void main(String[] args) throws IOException {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-precios");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "estado");

        var builder = new StreamsBuilder();
        KStream<String, String> cambios = builder.stream("precios");
        cambios.foreach((producto, precio) -> System.out.println("hecho  " + producto + " = " + precio));
        cambios.toTable(Materialized.as("precios-actuales"));

        var streams = new KafkaStreams(builder.build(), props);
        streams.start();

        System.out.println("Pulsa Intro para ver la tabla");
        System.in.read();
        ReadOnlyKeyValueStore<String, String> tabla = streams.store(
                StoreQueryParameters.fromNameAndType("precios-actuales", QueryableStoreTypes.keyValueStore()));
        try (var filas = tabla.all()) {
            filas.forEachRemaining(fila -> System.out.println("tabla  " + fila.key + " = " + fila.value));
        }
        streams.close();
    }
}
