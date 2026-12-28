package brujula;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public class Importes {

    // suma de unidades x precio x (1 - descuento) de cada línea
    static BigDecimal importe(JsonNode pedido) {
        var total = BigDecimal.ZERO;
        for (var linea : pedido.get("lineas")) {
            var precio = new BigDecimal(linea.get("precio").asString());
            var descuento = new BigDecimal(linea.get("descuento").asString());
            var unidades = BigDecimal.valueOf(linea.get("unidades").asInt());
            total = total.add(precio.multiply(unidades)
                    .multiply(BigDecimal.ONE.subtract(descuento)));
        }
        return total.setScale(2, RoundingMode.HALF_UP);
    }

    public static void main(String[] args) throws IOException {
        var modo = args[0];                  // sin o con transacción
        var destino = "importes-" + modo;    // topic de salida y grupo
        int caerEn = Integer.parseInt(System.getenv().getOrDefault("CAER_EN", "0"));
        boolean con = modo.equals("con");
        var servidor = System.getenv()
                .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

        var lectura = new Properties();
        lectura.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servidor);
        lectura.put(ConsumerConfig.GROUP_ID_CONFIG, destino);
        lectura.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        lectura.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class);
        lectura.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        lectura.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        lectura.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        lectura.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);

        var escritura = new Properties();
        escritura.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servidor);
        escritura.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        escritura.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        if (con) {
            escritura.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "importes-1");
        }

        var json = new JsonMapper();
        int hechos = 0;
        try (var consumer = new KafkaConsumer<String, String>(lectura);
                var productor = new KafkaProducer<String, String>(escritura)) {
            if (con) {
                productor.initTransactions(); // aborta lo que dejara abierto otra ejecución
            }
            consumer.subscribe(List.of("pedidos"));
            int vacios = 0;
            while (vacios < 5) {
                var lote = consumer.poll(Duration.ofSeconds(1));
                if (lote.isEmpty()) {
                    vacios += consumer.assignment().isEmpty() ? 0 : 1;
                    continue;
                }
                vacios = 0;
                if (con) {
                    productor.beginTransaction();
                }
                for (var registro : lote) {
                    var pedido = json.readTree(registro.value());
                    var id = pedido.get("pedido_id").asString();
                    var valor = importe(pedido).toPlainString();
                    productor.send(new ProducerRecord<>(destino, id, valor));
                    if (++hechos == caerEn) {
                        productor.flush(); // lo enviado ya está en el topic
                        System.out.println(modo + ": caída tras " + hechos + " pedidos");
                        Runtime.getRuntime().halt(1);
                    }
                }
                if (con) { // los resultados y el avance se confirman a la vez
                    productor.sendOffsetsToTransaction(
                            lote.nextOffsets(), consumer.groupMetadata());
                    productor.commitTransaction();
                } else {
                    productor.flush();
                    consumer.commitSync(lote.nextOffsets());
                }
            }
        }
        System.out.println(modo + ": " + hechos + " pedidos calculados al volver");
    }
}
