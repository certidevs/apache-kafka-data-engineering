package esqueleto;

import java.util.Map;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.LogAndContinueProcessingExceptionHandler;

/** Toda la configuración sale de variables de entorno, con valores que sirven en local. */
record Configuracion(String aplicacion, String servidores, String entrada, String salida, String errores,
                     String garantia, int hilos, String estado) {

    static Configuracion desde(Map<String, String> entorno) {
        var entrada = entorno.getOrDefault("TOPIC_ENTRADA", "pedidos");
        return new Configuracion(
                entorno.getOrDefault("APLICACION", "esqueleto-streams"),
                entorno.getOrDefault("BOOTSTRAP_SERVERS", "localhost:9092"),
                entrada,
                entorno.getOrDefault("TOPIC_SALIDA", entrada + "-revisados"),
                entorno.getOrDefault("TOPIC_ERRORES", entrada + ".errores"),
                entorno.getOrDefault("GARANTIA", StreamsConfig.AT_LEAST_ONCE),
                Integer.parseInt(entorno.getOrDefault("HILOS", "1")),
                entorno.getOrDefault("DIRECTORIO_ESTADO", "estado"));
    }

    Properties propiedades() {
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, aplicacion);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, servidores);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, garantia);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, hilos);
        props.put(StreamsConfig.STATE_DIR_CONFIG, estado);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        // Un registro que no se puede leer o procesar se aparta y la aplicación sigue
        props.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueExceptionHandler.class);
        props.put(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueProcessingExceptionHandler.class);
        props.put(StreamsConfig.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, errores);
        return props;
    }
}
