package kafkaapp.configuration;

/** Корневая секция "Kafka" конфигурации. */
public record KafkaOptions(String bootstrapServers, String certificatesPath) {
    public KafkaOptions withBootstrapServers(String override) {
        return override == null || override.isBlank() ? this : new KafkaOptions(override, certificatesPath);
    }
}
