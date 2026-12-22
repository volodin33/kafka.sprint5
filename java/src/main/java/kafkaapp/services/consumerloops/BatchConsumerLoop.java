package kafkaapp.services.consumerloops;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.BooleanSupplier;
import kafkaapp.configuration.CommitMode;
import kafkaapp.configuration.ConsumerOptions;
import kafkaapp.messages.OrderMessage;
import kafkaapp.services.ConsumerAdapter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Читает пачками до BatchSize или до истечения BatchTimeoutMs после первой записи. */
public final class BatchConsumerLoop {

    private static final Logger log = LoggerFactory.getLogger(BatchConsumerLoop.class);
    private static final Duration POLL_SLICE = Duration.ofSeconds(1);

    public void run(ConsumerAdapter consumer, ConsumerOptions options, BooleanSupplier stopped) {
        List<ConsumerRecord<String, OrderMessage>> batch = new ArrayList<>(options.batchSize());
        long deadline = 0;
        while (!stopped.getAsBoolean()) {
            Duration timeout = batch.isEmpty() ? POLL_SLICE : Duration.ofNanos(deadline - System.nanoTime());
            if (timeout.isNegative() || timeout.isZero()) {
                flushBatch(consumer, options, batch);
                continue;
            }

            ConsumerRecords<String, OrderMessage> records;
            try {
                records = consumer.poll(timeout);
            } catch (WakeupException e) {
                if (stopped.getAsBoolean()) {
                    break;
                }
                throw e;
            } catch (AuthenticationException | AuthorizationException e) {
                throw e;
            } catch (KafkaException e) {
                log.error("Consumer '{}' consume error: {}", options.name(), e.getMessage(), e);
                continue;
            }

            if (records.isEmpty() && !batch.isEmpty()) {
                flushBatch(consumer, options, batch);
            }
            for (ConsumerRecord<String, OrderMessage> record : records) {
                if (batch.isEmpty()) {
                    deadline = System.nanoTime() + Duration.ofMillis(options.batchTimeoutMs()).toNanos();
                }
                batch.add(record);
                if (batch.size() == options.batchSize()) {
                    flushBatch(consumer, options, batch);
                }
            }
        }
        if (!batch.isEmpty()) {
            flushBatch(consumer, options, batch);
        }
    }

    private void flushBatch(ConsumerAdapter consumer, ConsumerOptions options,
                            List<ConsumerRecord<String, OrderMessage>> batch) {
        // Один poll может вернуть несколько пачек. Фиксируем только обработанные записи.
        var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
        for (ConsumerRecord<String, OrderMessage> record : batch) {
            log.info("Consumer '{}' received {}[{}]@{}: Id={} Description={} Key={}",
                options.name(), record.topic(), record.partition(), record.offset(),
                record.value().id(), record.value().description(), record.key());
            offsets.put(new TopicPartition(record.topic(), record.partition()),
                new OffsetAndMetadata(record.offset() + 1));
        }

        if (options.commitMode() == CommitMode.Manual) {
            consumer.commitSync(offsets);
            log.info("Consumer '{}' committed batch size: {}", options.name(), batch.size());
        }
        batch.clear();
    }
}
