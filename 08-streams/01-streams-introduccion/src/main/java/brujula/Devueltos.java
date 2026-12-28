package brujula;

import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;

public class Devueltos {

    public static void main(String[] args) {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-entregados"); // el mismo que Entregados
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        var builder = new StreamsBuilder();
        builder.<String, String>stream("pedidos")
                .filter((cliente, json) -> "Devuelto".equals(Entregados.JSON.readTree(json).path("estado").asString()))
                .to("pedidos-devueltos");

        var streams = new KafkaStreams(builder.build(), props);
        streams.setStateListener((nuevo, anterior) -> System.out.println(anterior + " -> " + nuevo));
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}
