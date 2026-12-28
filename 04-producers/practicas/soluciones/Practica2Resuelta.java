package soluciones;

/*
 * Práctica 2 · Saber qué pedidos no han llegado
 *
 * send() no lanza el error del broker: lo entrega a la función que le pases. Completa
 * enviar(), que envía cada pedido al topic "pedidos" con su id como clave, espera con
 * flush() a que se resuelvan todos y devuelve los id que han fallado. No bloquees cada
 * envío con get(): así solo saldría un mensaje cada vez.
 *
 * No necesitas Kafka: un MockProducer que falla en los pedidos que le digas.
 * Ejecuta:  cd 04-producers/practicas && mvn -q compile exec:exec -Dmain=soluciones.Practica2Resuelta
 */
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.serialization.StringSerializer;

public class Practica2Resuelta {

    record Pedido(String id, String json) {
    }

    static List<String> enviar(Producer<String, String> productor, List<Pedido> pedidos) {
        var fallidos = java.util.Collections.synchronizedList(new ArrayList<String>());
        for (var pedido : pedidos) {
            productor.send(new ProducerRecord<>("pedidos", pedido.id(), pedido.json()), (datos, error) -> {
                if (error != null) {
                    fallidos.add(pedido.id());
                }
            });
        }
        productor.flush();
        return List.copyOf(fallidos);
    }

    /** Las respuestas del broker llegan al hacer flush(); para las claves de `rotos`, con error. */
    static class BrokerDePega extends MockProducer<String, String> {
        private final Set<String> rotos;
        private final List<String> enCola = new ArrayList<>();
        int esperas;

        BrokerDePega(Set<String> rotos) {
            super(false, null, new StringSerializer(), new StringSerializer());
            this.rotos = rotos;
        }

        @Override
        public synchronized java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata> send(
                ProducerRecord<String, String> registro, org.apache.kafka.clients.producer.Callback aviso) {
            enCola.add(registro.key());
            return super.send(registro, aviso);
        }

        @Override
        public synchronized void flush() {
            esperas++;
            for (var clave : enCola) {
                if (rotos.contains(clave)) {
                    errorNext(new RecordTooLargeException("el pedido es demasiado grande"));
                } else {
                    completeNext();
                }
            }
            enCola.clear();
        }
    }

    static void comprobar() {
        var pedidos = new ArrayList<Pedido>();
        for (int n = 1; n <= 8; n++) {
            pedidos.add(new Pedido("P" + n, "{\"pedido\": " + n + "}"));
        }
        var productor = new BrokerDePega(Set.of("P3", "P7"));
        var fallidos = enviar(productor, pedidos);
        afirmar(fallidos != null, "devuelve la lista de fallidos");
        afirmar(productor.history().stream().map(ProducerRecord::key).toList()
                        .equals(pedidos.stream().map(Pedido::id).toList()),
                "se envían todos los pedidos, con su id como clave");
        afirmar(productor.history().stream().allMatch(r -> r.topic().equals("pedidos")), "van al topic pedidos");
        afirmar(productor.esperas == 1, "llama a flush() una vez, al terminar, no " + productor.esperas);
        afirmar(List.copyOf(fallidos).equals(List.of("P3", "P7")), "fallan P3 y P7, no " + fallidos);
        afirmar(enviar(new BrokerDePega(Set.of()), pedidos).isEmpty(), "si no falla nada, la lista está vacía");
    }

    public static void main(String[] args) {
        // Si enviar() se queda esperando una respuesta que nunca llega, se corta
        var vigilante = new Thread(() -> {
            try {
                Thread.sleep(10_000);
                System.out.println("No pasa: enviar() se ha quedado esperando; usa la función de send() y flush()");
                System.exit(1);
            } catch (InterruptedException ignorada) {
                Thread.currentThread().interrupt();
            }
        });
        vigilante.setDaemon(true);
        vigilante.start();
        try {
            comprobar();
        } catch (UnsupportedOperationException e) {
            System.out.println("Sin resolver: " + e.getMessage());
            System.exit(1);
        } catch (AssertionError | IllegalStateException e) {
            System.out.println("No pasa: " + e.getMessage());
            System.exit(1);
        }
        System.out.println("Práctica superada");
    }

    static void afirmar(boolean condicion, String mensaje) {
        if (!condicion) {
            throw new AssertionError(mensaje);
        }
    }
}
