package brujula;

import java.math.BigDecimal;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public class Lineas {

    static final JsonMapper JSON = JsonMapper.builder().build();

    public static void main(String[] args) {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-lineas");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "estado");

        var builder = new StreamsBuilder();
        KStream<String, String> lineas = builder.<String, String>stream("pedidos")
                .filter((cliente, json) -> JSON.readTree(json).path("estado").asString().equals("Entregado"))
                .flatMapValues(json -> JSON.readTree(json).path("lineas").values()
                        .stream().map(JsonNode::toString).toList());

        var ramas = lineas.split(Named.as("importe-"))
                .branch((cliente, linea) -> importe(linea).compareTo(new BigDecimal("100")) >= 0, Branched.as("alto"))
                .defaultBranch(Branched.as("resto"));
        System.out.println("Ramas: " + ramas.keySet());
        ramas.get("importe-alto").mapValues(linea -> importe(linea).toPlainString()).to("lineas-altas");
        ramas.get("importe-resto").mapValues(linea -> importe(linea).toPlainString()).to("lineas-resto");

        lineas.map((cliente, linea) -> KeyValue.pair(JSON.readTree(linea).path("producto_id").asString(), linea))
                .groupByKey()
                .count(Materialized.as("lineas-por-producto"))
                .toStream()
                .to("lineas-por-producto", Produced.with(Serdes.String(), Serdes.Long()));

        var streams = new KafkaStreams(builder.build(), props);
        streams.setStateListener((nuevo, anterior) -> System.out.println(anterior + " -> " + nuevo));
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }

    static BigDecimal importe(String json) {
        var linea = JSON.readTree(json);
        return new BigDecimal(linea.path("precio").asString())
                .multiply(BigDecimal.valueOf(linea.path("unidades").asInt()))
                .multiply(BigDecimal.ONE.subtract(new BigDecimal(linea.path("descuento").asString())));
    }
}
