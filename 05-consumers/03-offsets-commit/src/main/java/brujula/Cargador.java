package brujula;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import tools.jackson.databind.json.JsonMapper;

public class Cargador {

    public static void main(String[] args) throws IOException, InterruptedException {
        var modo = args[0]; // auto, antes o despues
        // pedidos tras los que el programa se muere (0: nunca)
        int caerEn = Integer.parseInt(System.getenv().getOrDefault("CAER_EN", "0"));

        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "cargador-" + modo);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, modo.equals("auto"));
        // si el programa muere, el grupo lo da por perdido a los 10 segundos
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);

        var json = new JsonMapper();
        var destino = Path.of("hechos-" + modo + ".txt");
        int hechos = 0;
        try (var consumer = new KafkaConsumer<String, String>(props);
                var fichero = new PrintWriter(Files.newBufferedWriter(destino,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND), true)) {
            consumer.subscribe(List.of("pedidos"));
            int vacios = 0;
            while (vacios < 5) { // termina tras cinco segundos sin pedidos
                var lote = consumer.poll(Duration.ofSeconds(1));
                if (!lote.isEmpty()) {
                    vacios = 0;
                } else if (!consumer.assignment().isEmpty()) {
                    vacios++;
                }
                if (modo.equals("antes") && !lote.isEmpty()) {
                    consumer.commitSync(lote.nextOffsets()); // confirma y luego trabaja
                }
                for (var registro : lote) {
                    var pedido = json.readTree(registro.value())
                            .get("pedido_id").asString();
                    fichero.println(pedido); // cargar el pedido
                    Thread.sleep(2);
                    if (++hechos == caerEn) {
                        System.out.println(modo + ": caída tras " + hechos + " pedidos");
                        Runtime.getRuntime().halt(1); // como un kill -9
                    }
                }
                if (modo.equals("despues") && !lote.isEmpty()) {
                    consumer.commitSync(lote.nextOffsets()); // trabaja y luego confirma
                }
            }
        }
        System.out.println(modo + ": " + hechos + " pedidos cargados al volver");
    }
}
