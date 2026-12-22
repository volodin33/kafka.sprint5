package kafkaapp.services;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import kafkaapp.configuration.ConsumerOptions;
import kafkaapp.messages.OrderMessage;
import kafkaapp.services.consumerloops.BatchConsumerLoop;
import kafkaapp.services.consumerloops.SingleConsumerLoop;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;

/**
 * Поведение циклов чтения без живого Kafka: фейковый ConsumerAdapter
 * с заданными выборками и ограниченным числом вызовов poll.
 */
class ConsumerLoopsTest {

    private static final TopicPartition TP = new TopicPartition("orders", 0);

    private static ConsumerRecords<String, OrderMessage> records(OrderMessage... messages) {
        List<ConsumerRecord<String, OrderMessage>> list = new java.util.ArrayList<>();
        long offset = 0;
        for (OrderMessage message : messages) {
            list.add(new ConsumerRecord<>(TP.topic(), TP.partition(), offset++, "key", message));
        }
        return new ConsumerRecords<>(Map.of(TP, list));
    }

    private static ConsumerRecords<String, OrderMessage> empty() {
        return new ConsumerRecords<>(Map.of());
    }

    private static ConsumerOptions options(String commitModeRaw) {
        return new ConsumerOptions("c1", "orders", "g", true,
            "Earliest", commitModeRaw, null, null, null, 10, 5000, "Batch", "Json");
    }

    private static ConsumerOptions single() {
        return new ConsumerOptions("c1", TP.topic(), "g", true,
            "Earliest", "Manual", null, null, null, 10, 5000, "Single", "Json");
    }

    @Test
    void topicDenialEscapesBothLoopsWithoutRetryOrCommit() {
        var fake = new FakeConsumerAdapter();
        fake.failure = new TopicAuthorizationException(Set.of(TP.topic()));
        assertThrows(TopicAuthorizationException.class,
            () -> new SingleConsumerLoop().run(fake, single(), () -> fake.pollCount >= 2));
        assertEquals(1, fake.pollCount);
        fake.pollCount = 0;
        assertThrows(TopicAuthorizationException.class,
            () -> new BatchConsumerLoop().run(fake, options("Manual"), () -> fake.pollCount >= 2));
        assertEquals(1, fake.pollCount);
        assertEquals(0, fake.commits.size());
    }

    @Test
    void groupAndTlsFailuresKeepTheirOriginalType() {
        var fake = new FakeConsumerAdapter();
        for (var failure : List.of(new GroupAuthorizationException("group"), new SslAuthenticationException("TLS"))) {
            fake.failure = failure;
            fake.pollCount = 0;
            assertThrows(failure.getClass(),
                () -> new SingleConsumerLoop().run(fake, single(), () -> fake.pollCount > 0));
            fake.pollCount = 0;
            assertThrows(failure.getClass(),
                () -> new BatchConsumerLoop().run(fake, options("Manual"), () -> fake.pollCount > 0));
        }
    }

    @Test
    void emptyPollDoesNotTerminateSubscription() {
        var fake = new FakeConsumerAdapter();
        fake.polls.add(empty());
        fake.polls.add(records(msg(1)));
        new SingleConsumerLoop().run(fake, single(), () -> fake.pollCount >= 2);
        assertEquals(List.of(1L), fake.commits);
    }

    @Test
    void batchLoopCommitsOncePerBatch() {
        FakeConsumerAdapter fake = new FakeConsumerAdapter();
        fake.polls.add(records(msg(1), msg(2), msg(3)));
        BatchConsumerLoop loop = new BatchConsumerLoop();

        loop.run(fake, options("Manual"), () -> fake.pollCount >= 2);

        assertEquals(List.of(3L), fake.commits);
    }

    @Test
    void batchLoopCapsBatchAtBatchSize() {
        FakeConsumerAdapter fake = new FakeConsumerAdapter();
        // Одна выборка разбивается на 10 + 10 + 5 без пропуска записей.
        OrderMessage[] burst = new OrderMessage[25];
        for (int i = 0; i < burst.length; i++) {
            burst[i] = msg(i + 1);
        }
        fake.polls.add(records(burst));
        BatchConsumerLoop loop = new BatchConsumerLoop();

        loop.run(fake, options("Manual"), () -> fake.pollCount >= 2);

        assertEquals(List.of(10L, 20L, 25L), fake.commits);
    }

    @Test
    void batchLoopDoesNotCommitInAutoMode() {
        FakeConsumerAdapter fake = new FakeConsumerAdapter();
        fake.polls.add(records(msg(1), msg(2)));
        AtomicBoolean stopped = new AtomicBoolean();
        BatchConsumerLoop loop = new BatchConsumerLoop();

        // В Auto-режиме коммита нет — останавливаемся после первой пачки вручную.
        loop.run(fake, options("Auto"), () -> stopped.getAndSet(true));

        assertEquals(0, fake.commits.size());
    }

    @Test
    void singleLoopCommitsEveryMessageIndividually() {
        FakeConsumerAdapter fake = new FakeConsumerAdapter();
        fake.polls.add(records(msg(1), msg(2), msg(3)));
        SingleConsumerLoop loop = new SingleConsumerLoop();

        loop.run(fake, single(), () -> fake.pollCount >= 1);

        assertEquals(List.of(1L, 2L, 3L), fake.commits);
    }

    private static OrderMessage msg(int id) {
        return new OrderMessage(id, "description-" + id);
    }

    private static final class FakeConsumerAdapter implements ConsumerAdapter {
        private final Queue<ConsumerRecords<String, OrderMessage>> polls = new ArrayDeque<>();
        private final List<Long> commits = new ArrayList<>();
        private int pollCount;
        private RuntimeException failure;

        @Override
        public ConsumerRecords<String, OrderMessage> poll(Duration timeout) {
            pollCount++;
            if (failure != null) {
                throw failure;
            }
            ConsumerRecords<String, OrderMessage> next = polls.poll();
            return next != null ? next : empty();
        }

        @Override
        public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
            commits.add(offsets.get(TP).offset());
        }

        @Override
        public void wakeup() {
        }

        @Override
        public void close() {
        }
    }
}
