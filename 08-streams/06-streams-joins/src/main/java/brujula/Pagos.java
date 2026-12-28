package brujula;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.StreamJoined;

import tools.jackson.databind.json.JsonMapper;

public class Pagos {

    public static void main(String[] args) {
        var json = JsonMapper.builder().build();
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-pagos");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.STATE_DIR_CONFIG, "estado");

        var conFecha = Consumed.with(Serdes.String(), Serdes.String())
                .withTimestampExtractor((registro, anterior) -> OffsetDateTime
                        .parse(json.readTree((String) registro.value()).path("fecha").asString())
                        .toInstant().toEpochMilli());
        var builder = new StreamsBuilder();
        var pedidos = builder.stream("pedidos-nuevos", conFecha);
        var pagos = builder.stream("pagos", conFecha);

        pedidos.join(pagos, (pedido, pago) -> "pagado",
                        JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofHours(1)).before(Duration.ZERO),
                        StreamJoined.with(Serdes.String(), Serdes.String(), Serdes.String())
                                .withStoreName("pedidos-y-pagos"))
                .foreach((pedido, estado) -> System.out.println("pedido " + pedido + " " + estado));

        var streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}
