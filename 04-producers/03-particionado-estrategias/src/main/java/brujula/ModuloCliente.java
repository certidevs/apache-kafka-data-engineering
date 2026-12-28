package brujula;

import java.util.Map;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;

public class ModuloCliente implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {
        var cliente = Integer.parseInt((String) key);
        return cliente % cluster.partitionCountForTopic(topic);
    }

    @Override
    public void configure(Map<String, ?> configuracion) {
    }

    @Override
    public void close() {
    }
}
