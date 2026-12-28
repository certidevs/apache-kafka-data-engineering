package brujula;

import java.time.Duration;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.EmitStrategy;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;

import tools.jackson.databind.json.JsonMapper;

public class Topologias {

    static final JsonMapper JSON = JsonMapper.builder().build();

    public static Topology entregados() {
        var builder = new StreamsBuilder();
        var entregados = builder.stream("pedidos", Consumed.with(Serdes.String(), Serdes.String()))
                .filter((cliente, json) -> campo(json, "estado").equals("Entregado"));
        entregados.to("pedidos-entregados", Produced.with(Serdes.String(), Serdes.String()));

        var porCanal = entregados.groupBy((cliente, json) -> campo(json, "canal"),
                Grouped.with(Serdes.String(), Serdes.String()));
        porCanal.count(Materialized.as("entregados-por-canal"));
        porCanal.windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1)))
                .emitStrategy(EmitStrategy.onWindowClose())
                .count(Materialized.as("entregados-por-hora"))
                .toStream()
                .map((ventana, n) -> KeyValue.pair(ventana.key(), ventana.window().startTime() + " " + n))
                .to("resumen-por-hora", Produced.with(Serdes.String(), Serdes.String()));
        return builder.build();
    }

    static String campo(String json, String nombre) {
        return JSON.readTree(json).path(nombre).asString();
    }
}
