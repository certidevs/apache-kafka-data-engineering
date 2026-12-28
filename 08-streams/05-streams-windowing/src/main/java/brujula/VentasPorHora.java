package brujula;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Properties;
import java.util.Scanner;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.EmitStrategy;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;

import tools.jackson.databind.json.JsonMapper;

public class VentasPorHora {

    static final JsonMapper JSON = JsonMapper.builder().build();
    static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("dd/MM HH:mm")
            .withZone(ZoneId.of("Europe/Madrid"));
    static final Serde<BigDecimal> IMPORTE = Serdes.serdeFrom(
            (topic, valor) -> valor == null ? null : valor.toPlainString().getBytes(StandardCharsets.UTF_8),
            (topic, datos) -> datos == null ? null : new BigDecimal(new String(datos, StandardCharsets.UTF_8)));

    static String campo(String json, String nombre) {
        return JSON.readTree(json).path(nombre).asString();
    }

    public static void main(String[] args) {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-horas");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "estado");

        var builder = new StreamsBuilder();
        builder.stream("ventas", Consumed.with(Serdes.String(), Serdes.String())
                        .withTimestampExtractor((registro, anterior) ->
                                OffsetDateTime.parse(campo((String) registro.value(), "fecha"))
                                        .toInstant().toEpochMilli()))
                .filter((cliente, json) -> "Entregado".equals(campo(json, "estado")))
                .groupBy((cliente, json) -> "total")
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofHours(1), Duration.ofMinutes(60)))
                .emitStrategy(EmitStrategy.onWindowClose())
                .aggregate(
                        () -> BigDecimal.ZERO,
                        (clave, json, suma) -> suma.add(new BigDecimal(campo(json, "total"))),
                        Materialized.<String, BigDecimal, WindowStore<Bytes, byte[]>>as("ventas-por-hora")
                                .withValueSerde(IMPORTE)
                                .withRetention(Duration.ofDays(7)))
                .toStream()
                .filter((ventana, suma) -> ventana.window().startTime()
                        .isAfter(Instant.parse("2025-12-31T00:00:00Z")))
                .foreach((ventana, suma) ->
                        System.out.println(HORA.format(ventana.window().startTime()) + "  " + suma));

        var streams = new KafkaStreams(builder.build(), props);
        streams.setStateListener((nuevo, anterior) -> {
            if (nuevo == KafkaStreams.State.RUNNING) {
                System.out.println("En marcha: Intro para ver los descartados, salir para cerrar");
            }
        });
        streams.start();

        var teclado = new Scanner(System.in);
        while (teclado.hasNextLine() && !teclado.nextLine().equals("salir")) {
            var descartados = streams.metrics().values().stream()
                    .filter(m -> m.metricName().name().equals("dropped-records-total"))
                    .mapToDouble(m -> ((Number) m.metricValue()).doubleValue())
                    .sum();
            System.out.println("Descartados por llegar tarde: " + Math.round(descartados));
        }
        streams.close();
    }
}
