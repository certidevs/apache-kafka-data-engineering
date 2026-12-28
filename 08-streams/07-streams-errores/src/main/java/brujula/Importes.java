package brujula;

import java.math.BigDecimal;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;

import tools.jackson.databind.json.JsonMapper;

public class Importes {

    record Pedido(Integer cliente_id, String total) {
    }

    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Serde<Pedido> PEDIDO = Serdes.serdeFrom(
            (topic, pedido) -> JSON.writeValueAsBytes(pedido),
            (topic, datos) -> JSON.readValue(datos, Pedido.class));

    static Topology topologia() {
        var builder = new StreamsBuilder();
        builder.stream("pedidos", Consumed.with(Serdes.String(), PEDIDO))
                .mapValues(Importes::importe)
                .to("importes", Produced.with(Serdes.String(), Serdes.String()));
        return builder.build();
    }

    static String importe(Pedido pedido) {
        if (pedido.cliente_id() == null) {
            throw new IllegalArgumentException("pedido sin cliente_id");
        }
        return new BigDecimal(pedido.total()).toPlainString();
    }

    static Properties propiedades() {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-importes");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        return props;
    }

    public static void main(String[] args) {
        var streams = new KafkaStreams(topologia(), propiedades());
        streams.setStateListener((nuevo, anterior) -> System.out.println(anterior + " -> " + nuevo));
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}
