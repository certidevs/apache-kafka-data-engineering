package brujula;

import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;

import tools.jackson.databind.json.JsonMapper;

public class Entregados {

    static final JsonMapper JSON = JsonMapper.builder().build();

    public static void main(String[] args) {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-entregados");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        var builder = new StreamsBuilder();
        builder.<String, String>stream("pedidos")
                .filter((cliente, json) -> "Entregado".equals(JSON.readTree(json).path("estado").asString()))
                .to("pedidos-entregados");

        var topologia = builder.build();
        System.out.println(topologia.describe());

        var streams = new KafkaStreams(topologia, props);
        streams.setStateListener((nuevo, anterior) -> {
            if (nuevo == KafkaStreams.State.RUNNING) {
                var mias = streams.metadataForLocalThreads().stream()
                        .flatMap(hilo -> hilo.activeTasks().stream())
                        .flatMap(tarea -> tarea.topicPartitions().stream())
                        .map(Object::toString).sorted().toList();
                System.out.println("En marcha con " + mias);
            }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}
