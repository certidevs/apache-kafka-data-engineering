package brujula;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Properties;

import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EntregadosTest {

    TopologyTestDriver motor;
    TestInputTopic<String, String> pedidos;
    TestOutputTopic<String, String> entregados;
    TestOutputTopic<String, String> resumen;

    @BeforeEach
    void arrancar() {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "prueba");
        motor = new TopologyTestDriver(Topologias.entregados(), props);
        pedidos = motor.createInputTopic("pedidos", new StringSerializer(), new StringSerializer());
        entregados = motor.createOutputTopic("pedidos-entregados", new StringDeserializer(), new StringDeserializer());
        resumen = motor.createOutputTopic("resumen-por-hora", new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void cerrar() {
        motor.close();
    }

    static String pedido(String canal, String estado) {
        return "{\"canal\": \"%s\", \"estado\": \"%s\"}".formatted(canal, estado);
    }

    @Test
    void unPedidoEntregadoSaleConLaClaveDelCliente() {
        pedidos.pipeInput("24", pedido("Web", "Entregado"));

        assertEquals(new KeyValue<>("24", pedido("Web", "Entregado")), entregados.readKeyValue());
    }

    @Test
    void unPedidoCanceladoNoSale() {
        pedidos.pipeInput("5", pedido("Web", "Cancelado"));

        assertTrue(entregados.isEmpty());
    }

    @Test
    void elAlmacenCuentaPorCanal() {
        pedidos.pipeInput("1", pedido("Web", "Entregado"));
        pedidos.pipeInput("2", pedido("Web", "Entregado"));
        pedidos.pipeInput("3", pedido("App", "Entregado"));

        KeyValueStore<String, Long> almacen = motor.getKeyValueStore("entregados-por-canal");
        assertEquals(2L, almacen.get("Web"));
        assertEquals(1L, almacen.get("App"));
    }

    @Test
    void elResumenSaleCuandoCierraLaHora() {
        pedidos.pipeInput("1", pedido("Web", "Entregado"), Instant.parse("2026-01-10T09:05:00Z"));
        pedidos.pipeInput("2", pedido("Web", "Entregado"), Instant.parse("2026-01-10T09:40:00Z"));
        assertTrue(resumen.isEmpty());

        pedidos.pipeInput("3", pedido("Web", "Entregado"), Instant.parse("2026-01-10T10:02:00Z"));

        assertEquals(new KeyValue<>("Web", "2026-01-10T09:00:00Z 2"), resumen.readKeyValue());
    }

    @Test
    void unJsonCortadoDetieneLaTopologia() {
        assertThrows(StreamsException.class, () -> pedidos.pipeInput("7", "{\"estado\": \"Ent"));
    }
}
