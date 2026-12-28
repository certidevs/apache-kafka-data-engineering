package brujula;

import java.util.Properties;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.LogAndContinueProcessingExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;

public class Apartar {

    static final int MINIMO = 10;      // con menos registros leídos no se decide
    static final int PORCENTAJE = 50;  // si se aparta más que esto, se para

    static Properties propiedades() {
        var props = Importes.propiedades();
        props.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class);
        props.put(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueProcessingExceptionHandler.class);
        props.put(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "pedidos-apartados");
        return props;
    }

    public static void main(String[] args) throws InterruptedException {
        var streams = new KafkaStreams(Importes.topologia(), propiedades());
        streams.setUncaughtExceptionHandler(error -> StreamThreadExceptionResponse.SHUTDOWN_CLIENT);
        streams.setStateListener((nuevo, anterior) -> System.out.println(anterior + " -> " + nuevo));
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();

        long vistos = 0;
        while (!streams.state().hasCompletedShutdown()) {
            var apartados = contador(streams, "dropped-records-total");
            var leidos = contador(streams, "records-consumed-total");
            if (apartados != vistos) {
                System.out.println("Apartados: " + apartados + " de " + leidos + " leídos");
                vistos = apartados;
            }
            if (leidos >= MINIMO && apartados * 100 > leidos * PORCENTAJE) {
                System.out.println("Apartados: más del " + PORCENTAJE + " %, paro");
                streams.close();
            }
            Thread.sleep(1000);
        }
    }

    static long contador(KafkaStreams streams, String nombre) {
        return Math.round(streams.metrics().values().stream()
                .filter(m -> m.metricName().name().equals(nombre))
                // Algunos contadores se repiten desglosados por topic: se toma solo el total
                .filter(m -> !m.metricName().tags().containsKey("topic"))
                .mapToDouble(m -> ((Number) m.metricValue()).doubleValue())
                .sum());
    }
}
