package brujula;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.Scanner;
import java.util.TreeMap;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.QueryableStoreTypes;

import tools.jackson.databind.json.JsonMapper;

public class VentasPorCanal {

    static final JsonMapper JSON = JsonMapper.builder().build();

    // El importe viaja como texto: "390.50"
    static final Serde<BigDecimal> IMPORTE = Serdes.serdeFrom(
            (topic, valor) -> valor == null ? null : valor.toPlainString().getBytes(StandardCharsets.UTF_8),
            (topic, datos) -> datos == null ? null : new BigDecimal(new String(datos, StandardCharsets.UTF_8)));

    static String campo(String json, String nombre) {
        return JSON.readTree(json).path(nombre).asString();
    }

    public static void main(String[] args) {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-ventas");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "estado");

        var builder = new StreamsBuilder();
        builder.<String, String>stream("pedidos")
                .filter((cliente, json) -> "Entregado".equals(campo(json, "estado")))
                .groupBy((cliente, json) -> campo(json, "canal"))
                .aggregate(
                        () -> BigDecimal.ZERO,
                        (canal, json, suma) -> suma.add(new BigDecimal(campo(json, "total"))),
                        Materialized.<String, BigDecimal, KeyValueStore<Bytes, byte[]>>as("sumas-por-canal")
                                .withValueSerde(IMPORTE))
                .toStream()
                .to("ventas-por-canal", Produced.with(Serdes.String(), IMPORTE));

        var streams = new KafkaStreams(builder.build(), props);
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition p, String almacen, long desde, long hasta) {
                System.out.println("Partición " + p.partition() + ", cambios por leer: " + (hasta - desde));
            }

            @Override
            public void onBatchRestored(TopicPartition p, String almacen, long hasta, long cuantos) {
            }

            @Override
            public void onRestoreEnd(TopicPartition p, String almacen, long total) {
                System.out.println("Partición " + p.partition() + ", cambios leídos: " + total);
            }
        });
        streams.setStateListener((nuevo, anterior) -> {
            if (nuevo == KafkaStreams.State.RUNNING) {
                System.out.println("En marcha: pulsa Intro para ver las sumas o escribe salir");
            }
        });
        streams.start();

        var teclado = new Scanner(System.in);
        while (teclado.hasNextLine() && !teclado.nextLine().equals("salir")) {
            var almacen = streams.store(StoreQueryParameters.fromNameAndType(
                    "sumas-por-canal", QueryableStoreTypes.<String, BigDecimal>keyValueStore()));
            var porCanal = new TreeMap<String, BigDecimal>(); // ordenadas por canal
            try (var sumas = almacen.all()) {
                sumas.forEachRemaining(par -> porCanal.put(par.key, par.value));
            }
            porCanal.forEach((canal, suma) -> System.out.println(canal + " " + suma));
        }
        streams.close();
    }
}
