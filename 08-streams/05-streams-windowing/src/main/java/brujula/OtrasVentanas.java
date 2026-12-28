package brujula;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.Properties;
import java.util.Scanner;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.WindowStore;

/** Las otras ventanas sobre el topic ventas. Se elige con VENTANA=saltarina, sesion o dia. */
public class OtrasVentanas {

    static final Instant ULTIMO_DIA = Instant.parse("2025-12-30T23:00:00Z"); // el 31 en Madrid
    static final Duration TRES_HORAS = Duration.ofHours(3);

    public static void main(String[] args) {
        var modo = System.getenv().getOrDefault("VENTANA", "saltarina");
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "brujula-ventanas-" + modo);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("BOOTSTRAP", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATE_DIR_CONFIG, "estado");

        var builder = new StreamsBuilder();
        KStream<String, String> ventas = builder
                .stream("ventas", Consumed.with(Serdes.String(), Serdes.String())
                        .withTimestampExtractor((registro, anterior) -> OffsetDateTime
                                .parse(VentasPorHora.campo((String) registro.value(), "fecha"))
                                .toInstant().toEpochMilli()))
                .filter((cliente, json) -> "Entregado".equals(VentasPorHora.campo(json, "estado")));

        switch (modo) {
            case "saltarina" -> ventas.groupBy((cliente, json) -> "total")
                    .windowedBy(TimeWindows.ofSizeWithNoGrace(TRES_HORAS).advanceBy(Duration.ofHours(1)))
                    .aggregate(() -> BigDecimal.ZERO,
                            (clave, json, suma) -> sumar(suma, json),
                            Materialized.<String, BigDecimal, WindowStore<Bytes, byte[]>>as("ventanas")
                                    .withValueSerde(VentasPorHora.IMPORTE)
                                    .withRetention(Duration.ofDays(7)));
            case "sesion" -> ventas.groupBy((cliente, json) -> "total")
                    .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofHours(1)))
                    .aggregate(() -> BigDecimal.ZERO,
                            (clave, json, suma) -> sumar(suma, json),
                            (clave, a, b) -> a.add(b), // une dos sesiones
                            Materialized.<String, BigDecimal, SessionStore<Bytes, byte[]>>as("ventanas")
                                    .withValueSerde(VentasPorHora.IMPORTE)
                                    .withRetention(Duration.ofDays(7)));
            case "dia" -> ventas.groupBy((cliente, json) -> OffsetDateTime
                            .parse(VentasPorHora.campo(json, "fecha"))
                            .atZoneSameInstant(ZoneId.of("Europe/Madrid")).toLocalDate().toString())
                    .aggregate(() -> BigDecimal.ZERO,
                            (dia, json, suma) -> sumar(suma, json),
                            Materialized.<String, BigDecimal, KeyValueStore<Bytes, byte[]>>as("ventanas")
                                    .withValueSerde(VentasPorHora.IMPORTE));
            default -> throw new IllegalArgumentException("VENTANA debe ser saltarina, sesion o dia");
        }

        var streams = new KafkaStreams(builder.build(), props);
        streams.setStateListener((nuevo, anterior) -> {
            if (nuevo == KafkaStreams.State.RUNNING) {
                System.out.println("En marcha: Intro para ver las ventanas, salir para cerrar");
            }
        });
        streams.start();

        var teclado = new Scanner(System.in);
        while (teclado.hasNextLine() && !teclado.nextLine().equals("salir")) {
            mostrar(streams, modo);
        }
        streams.close();
    }

    static BigDecimal sumar(BigDecimal suma, String json) {
        return suma.add(new BigDecimal(VentasPorHora.campo(json, "total")));
    }

    static void mostrar(KafkaStreams streams, String modo) {
        switch (modo) {
            case "saltarina" -> {
                var almacen = streams.store(StoreQueryParameters.fromNameAndType(
                        "ventanas", QueryableStoreTypes.<String, BigDecimal>windowStore()));
                try (var filas = almacen.fetch("total", ULTIMO_DIA, ULTIMO_DIA.plus(Duration.ofDays(2)))) {
                    filas.forEachRemaining(fila -> {
                        var inicio = Instant.ofEpochMilli(fila.key);
                        System.out.println(VentasPorHora.HORA.format(inicio) + " a "
                                + VentasPorHora.HORA.format(inicio.plus(TRES_HORAS)) + "  " + fila.value);
                    });
                }
            }
            case "sesion" -> {
                var almacen = streams.store(StoreQueryParameters.fromNameAndType(
                        "ventanas", QueryableStoreTypes.<String, BigDecimal>sessionStore()));
                try (var filas = almacen.fetch("total")) {
                    filas.forEachRemaining(fila -> {
                        var sesion = fila.key.window();
                        if (!sesion.startTime().isBefore(ULTIMO_DIA)) {
                            System.out.println(VentasPorHora.HORA.format(sesion.startTime()) + " a "
                                    + VentasPorHora.HORA.format(sesion.endTime()) + "  " + fila.value);
                        }
                    });
                }
            }
            default -> {
                var almacen = streams.store(StoreQueryParameters.fromNameAndType(
                        "ventanas", QueryableStoreTypes.<String, BigDecimal>keyValueStore()));
                try (var filas = almacen.all()) {
                    filas.forEachRemaining(fila -> System.out.println(fila.key + "  " + fila.value));
                }
            }
        }
    }
}
