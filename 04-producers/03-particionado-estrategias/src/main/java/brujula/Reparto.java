package brujula;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Properties;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.json.JsonMapper;

public class Reparto {

    public static void main(String[] args) throws IOException {
        var modo = args[0];
        var topic = args.length > 1 ? args[1] : "pedidos";
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // Con -Dparticionador=... se usa otra regla de reparto
        var particionador = System.getProperty("particionador");
        if (particionador != null) {
            props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, particionador);
        }

        var json = new JsonMapper();
        var lineas = Files.readAllLines(Path.of("datos/pedidos.txt"));
        var destino = new int[lineas.size()];
        var porParticion = new TreeMap<Integer, Integer>();
        var delCliente24 = new TreeSet<Integer>();

        try (var productor = new KafkaProducer<String, String>(props)) {
            productor.partitionsFor(topic).forEach(p -> porParticion.put(p.partition(), 0));
            for (int i = 0; i < lineas.size(); i++) {
                var partes = lineas.get(i).split("\\|", 2);
                var clave = switch (modo) {
                    case "sin-clave" -> null;
                    case "canal" -> json.readTree(partes[1]).get("canal").asString();
                    default -> partes[0];
                };
                var posicion = i;
                var cliente = partes[0];
                productor.send(new ProducerRecord<>(topic, clave, partes[1]), (datos, error) -> {
                    if (error != null) {
                        System.out.println("Error: " + error.getMessage());
                        return;
                    }
                    destino[posicion] = datos.partition();
                    porParticion.merge(datos.partition(), 1, Integer::sum);
                    if (cliente.equals("24")) {
                        delCliente24.add(datos.partition());
                    }
                });
            }
        }

        System.out.println("Pedidos por partición: " + porParticion);
        System.out.println("El cliente 24 cae en: " + delCliente24);
        if (modo.equals("sin-clave")) {
            var tandas = new ArrayList<String>();
            var desde = 0;
            for (int i = 1; i <= destino.length && tandas.size() < 6; i++) {
                if (i == destino.length || destino[i] != destino[desde]) {
                    tandas.add((i - desde) + " a la " + destino[desde]);
                    desde = i;
                }
            }
            System.out.println("Primeras tandas: " + String.join(", ", tandas));
        }
    }
}
