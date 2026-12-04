package io.smallrye.reactive.messaging.kafka.fault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.smallrye.reactive.messaging.kafka.IncomingKafkaRecord;
import io.smallrye.reactive.messaging.kafka.KafkaConnectorIncomingConfiguration;
import io.smallrye.reactive.messaging.kafka.base.UnsatisfiedInstance;
import io.smallrye.reactive.messaging.kafka.impl.ReactiveKafkaConsumer;
import io.smallrye.reactive.messaging.test.common.config.MapBasedConfig;
import io.vertx.core.internal.VertxInternal;
import io.vertx.mutiny.core.Vertx;

/**
 * The retry consumer of the delayed retry topic must not commit past a retried record that is still in progress
 * (#3655).
 */
class KafkaDelayedRetryTopicCommitTest {

    private static final String RETRY_TOPIC = "my-topic_retry_1000";
    private static final TopicPartition RETRY_PARTITION = new TopicPartition(RETRY_TOPIC, 0);

    private Vertx vertx;
    private MockConsumer<String, String> mockConsumer;
    private ReactiveKafkaConsumer<String, String> retryConsumer;

    @BeforeEach
    void setUp() {
        vertx = Vertx.vertx();
        mockConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
    }

    @AfterEach
    void tearDown() {
        if (retryConsumer != null) {
            retryConsumer.close();
        }
        vertx.closeAndAwait();
    }

    @Test
    void retryConsumerDoesNotCommitPastARecordStillInProgress() {
        KafkaConnectorIncomingConfiguration config = new KafkaConnectorIncomingConfiguration(new MapBasedConfig()
                .with("channel-name", "my-topic")
                .with("topic", "my-topic")
                .with("graceful-shutdown", false)
                .with("health-enabled", false)
                .with("tracing-enabled", false)
                .with("lazy-client", true)
                .with("client.id", UUID.randomUUID().toString())
                .with("auto.commit.interval.ms", 100)
                .with("value.deserializer", StringDeserializer.class.getName()));
        String group = "kafka-delayed-retry-topic-" + UUID.randomUUID();
        retryConsumer = new ReactiveKafkaConsumer<>(config, UnsatisfiedInstance.instance(),
                UnsatisfiedInstance.instance(), group, -1, (t, f) -> {
                },
                ((VertxInternal) vertx.getDelegate()).createEventLoopContext(), c -> {
                });
        retryConsumer.injectClient(mockConsumer);

        KafkaDelayedRetryTopic retryTopic = new KafkaDelayedRetryTopic("my-topic", vertx, config, List.of(RETRY_TOPIC),
                1, 60000, null, null, null, retryConsumer, (t, f) -> {
                });
        retryTopic.capture(((VertxInternal) vertx.getDelegate()).createEventLoopContext());

        List<IncomingKafkaRecord<?, ?>> received = new CopyOnWriteArrayList<>();
        retryTopic.retryStream().subscribe().with(received::add);

        mockConsumer.updateBeginningOffsets(Map.of(RETRY_PARTITION, 0L));
        mockConsumer.schedulePollTask(() -> {
            mockConsumer.rebalance(List.of(RETRY_PARTITION));
            // No timestamp, so neither record waits for a delay.
            mockConsumer.addRecord(new ConsumerRecord<>(RETRY_TOPIC, 0, 0, "k", "slow-A"));
            mockConsumer.addRecord(new ConsumerRecord<>(RETRY_TOPIC, 0, 1, "k", "fast-B"));
        });
        await().until(() -> received.size() == 2);
        IncomingKafkaRecord<?, ?> slowA = recordAt(received, 0);
        IncomingKafkaRecord<?, ?> fastB = recordAt(received, 1);

        // B finishes while A is still being processed: nothing may be committed yet.
        fastB.ack().toCompletableFuture().join();
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5))
                .until(() -> committedOffset() == null);

        // A finishes: both records are done, so the next offset to read is 2.
        slowA.ack().toCompletableFuture().join();
        await().untilAsserted(() -> assertThat(committedOffset()).isEqualTo(2L));
    }

    @Test
    void retryDelayIsAddedToTheUnprocessedRecordMaxAge() {
        List<String> topics = List.of("my-topic_retry_10000", "my-topic_retry_50000", "my-topic_retry_20000");
        assertThat(KafkaDelayedRetryTopic.getRetryUnprocessedRecordMaxAge(120000, topics)).isEqualTo(170000);
        // 0 or less disables the health check, and stays disabled.
        assertThat(KafkaDelayedRetryTopic.getRetryUnprocessedRecordMaxAge(0, topics)).isEqualTo(0);
    }

    private Long committedOffset() {
        OffsetAndMetadata committed = mockConsumer.committed(Set.of(RETRY_PARTITION)).get(RETRY_PARTITION);
        return committed == null ? null : committed.offset();
    }

    private static IncomingKafkaRecord<?, ?> recordAt(List<IncomingKafkaRecord<?, ?>> records, long offset) {
        return records.stream().filter(r -> r.getOffset() == offset).findFirst().orElseThrow();
    }
}
