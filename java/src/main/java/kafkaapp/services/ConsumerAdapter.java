package kafkaapp.services;

import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import kafkaapp.messages.OrderMessage;

/**
 * Узкий контракт потребителя, достаточный для циклов чтения.
 * Позволяет тестировать батч-логику без живого Kafka-кластера.
 */
public interface ConsumerAdapter extends AutoCloseable {

    /** Аналог Confluent Consumer.Consume(timeout): пустая выборка при таймауте. */
    ConsumerRecords<String, OrderMessage> poll(Duration timeout);

    /** Коммит конкретных позиций (аналог Commit(consumeResult)). */
    void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets);

    /** Прерывание блокирующего poll из другого потока. */
    void wakeup();

    @Override
    void close();
}
