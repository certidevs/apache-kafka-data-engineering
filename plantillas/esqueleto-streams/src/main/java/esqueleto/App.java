package esqueleto;

import java.util.concurrent.CountDownLatch;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class App {

    private static final Logger REGISTRO = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws InterruptedException {
        var configuracion = Configuracion.desde(System.getenv());
        var parada = new CountDownLatch(1);
        var streams = new KafkaStreams(Topologia.de(configuracion), configuracion.propiedades());
        streams.setUncaughtExceptionHandler(error -> {
            REGISTRO.error("Error no controlado", error);
            return StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        streams.setStateListener((nuevo, anterior) -> {
            REGISTRO.info("{} -> {}", anterior, nuevo);
            if (nuevo == KafkaStreams.State.ERROR) {
                parada.countDown();
            }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            parada.countDown();
        }));
        streams.start();
        parada.await();
        if (streams.state() == KafkaStreams.State.ERROR) {
            System.exit(1);
        }
    }
}
