package brujula;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Almacen {

    static final AtomicLong ULTIMO = new AtomicLong(System.currentTimeMillis());

    static Properties propiedades(String grupo) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, grupo);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }

    // sigue trabajando hasta que pasan 15 segundos sin avisos
    static boolean quedanAvisos() {
        return System.currentTimeMillis() - ULTIMO.get() < 15_000;
    }

    static void prepara(int quien, ConsumerRecord<String, String> aviso, String resto) {
        ULTIMO.set(System.currentTimeMillis());
        System.out.println("trabajador " + quien + ": " + aviso.value() + resto);
        try {
            Thread.sleep(1_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        ULTIMO.set(System.currentTimeMillis());
    }

    // grupo normal: cada partición es de un solo trabajador
    static void conGrupo(int quien) {
        var props = propiedades("almacen-grupo");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of("avisos"));
            while (quedanAvisos()) {
                for (var aviso : consumer.poll(Duration.ofSeconds(1))) {
                    prepara(quien, aviso, "");
                }
            }
        }
    }

    // share group: todos sacan avisos de la misma cola y confirman uno a uno
    static void conShareGroup(int quien) {
        var props = propiedades("almacen-tareas");
        props.put(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit");
        props.put(ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, "record_limit");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        try (var consumer = new KafkaShareConsumer<String, String>(props)) {
            consumer.subscribe(List.of("avisos"));
            while (quedanAvisos()) {
                for (var aviso : consumer.poll(Duration.ofSeconds(1))) {
                    int intento = aviso.deliveryCount().orElse((short) 1);
                    prepara(quien, aviso, " (intento " + intento + ")");
                    if (aviso.value().endsWith("sin-stock")) {
                        consumer.acknowledge(aviso, AcknowledgeType.RELEASE);
                    } else if (aviso.value().endsWith("direccion-mal")) {
                        consumer.acknowledge(aviso, AcknowledgeType.REJECT);
                    } else {
                        consumer.acknowledge(aviso, AcknowledgeType.ACCEPT);
                    }
                    consumer.commitSync();
                }
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        boolean share = args[0].equals("share");
        var hilos = new Thread[4];
        for (int i = 0; i < hilos.length; i++) {
            int quien = i + 1;
            hilos[i] = new Thread(() -> {
                if (share) {
                    conShareGroup(quien);
                } else {
                    conGrupo(quien);
                }
            });
            hilos[i].start();
        }
        for (var hilo : hilos) {
            hilo.join();
        }
        System.out.println("No quedan avisos");
    }
}
