package io.smallrye.reactive.messaging.kafka.fault;

import static io.smallrye.reactive.messaging.kafka.fault.KafkaDelayedRetryTopic.getNextTopic;
import static io.smallrye.reactive.messaging.kafka.fault.KafkaDelayedRetryTopic.resolveRetryDelays;
import static io.smallrye.reactive.messaging.kafka.fault.KafkaDelayedRetryTopic.resolveRetryTopics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class KafkaDelayedRetryTopicTest {

    @Test
    void explicitDelaysDoNotChangeDefaultTopicNames() {
        List<String> topics = resolveRetryTopics("orders", Optional.empty());
        assertThat(topics).containsExactly("orders_retry_10000", "orders_retry_20000", "orders_retry_50000");
        assertThat(resolveRetryDelays("orders", topics, Optional.empty()))
                .containsExactlyInAnyOrderEntriesOf(Map.of(topics.get(0), 10000, topics.get(1), 20000, topics.get(2), 50000));
        assertThat(resolveRetryDelays("orders", topics, Optional.of("5, 0, 7")))
                .containsExactlyInAnyOrderEntriesOf(Map.of(topics.get(0), 5, topics.get(1), 0, topics.get(2), 7));
    }

    @Test
    void preservesLegacyDelayParsing() {
        assertThat(resolveRetryDelays("orders", List.of("orders_10", "15", "orders_-1"), Optional.empty()))
                .containsExactlyInAnyOrderEntriesOf(Map.of("orders_10", 10, "15", 15, "orders_-1", -1));
    }

    @Test
    void acceptsRepeatedRetryTopicsWithTheSameDelay() {
        List<String> topics = resolveRetryTopics("orders", Optional.of("orders-retry,orders-retry"));
        assertThat(resolveRetryDelays("orders", topics, Optional.of("10,10"))).containsOnlyKeys("orders-retry");
        assertThat(getNextTopic(topics, "orders-dlq", -1, 1)).isEqualTo("orders-retry");
        assertThat(getNextTopic(topics, "orders-dlq", -1, 2)).isEqualTo("orders-dlq");
    }

    @Test
    void rejectsConflictingDelaysForTheSameTopic() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> resolveRetryDelays("orders", List.of("orders-retry", "orders-retry"), Optional.of("10,20")))
                .withMessageContaining("assigns different delays to retry topic `orders-retry`");
    }

    @Test
    void requiresOneDelayPerRetryTopic() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> resolveRetryDelays("orders", List.of("retry-first", "retry-second"), Optional.of("10")))
                .withMessageContaining("expected 2, got 1");
    }

    @ParameterizedTest
    @ValueSource(strings = { "10,", "10, ", "10,abc", "10,-1", "10,2147483648" })
    void rejectsMalformedExplicitDelays(String delays) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> resolveRetryDelays("orders", List.of("retry-first", "retry-second"), Optional.of(delays)))
                .withMessageContaining("`delayed-retry-topic.delays`")
                .withMessageContaining("`retry-second`")
                .withMessageContaining("`orders`");
    }

    static Stream<Arguments> retryTopic() {
        return Stream.of(
                Arguments.of(List.of("topic1", "topic2", "topic3"), -1, 0, "topic1"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), -1, 1, "topic2"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), -1, 2, "topic3"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), -1, 3, "deadTopic"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 0, 0, "topic1"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 0, 1, "topic2"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 0, 2, "topic3"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 0, 3, "deadTopic"),
                Arguments.of(List.of("topic1"), -1, 0, "topic1"),
                Arguments.of(List.of("topic1"), -1, 1, "deadTopic"),
                Arguments.of(List.of("topic1"), 0, 0, "topic1"),
                Arguments.of(List.of("topic1"), 0, 1, "deadTopic"));
    }

    static Stream<Arguments> retryTopicMaxRetries() {
        return Stream.of(
                Arguments.of(List.of("topic1", "topic2", "topic3"), 1, 0, "topic1"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 1, 1, "deadTopic"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 1, 2, "deadTopic"),

                Arguments.of(List.of("topic1", "topic2", "topic3"), 2, 0, "topic1"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 2, 1, "topic2"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 2, 2, "deadTopic"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 2, 3, "deadTopic"),

                Arguments.of(List.of("topic1", "topic2", "topic3"), 3, 0, "topic1"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 3, 1, "topic2"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 3, 2, "topic3"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 3, 3, "deadTopic"),

                Arguments.of(List.of("topic1", "topic2", "topic3"), 4, 0, "topic1"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 4, 1, "topic2"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 4, 2, "topic3"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 4, 3, "topic3"),
                Arguments.of(List.of("topic1", "topic2", "topic3"), 4, 4, "deadTopic"),

                Arguments.of(List.of("topic1"), 3, 1, "topic1"),
                Arguments.of(List.of("topic1"), 3, 2, "topic1"),
                Arguments.of(List.of("topic1"), 3, 3, "deadTopic"),
                Arguments.of(List.of("topic1"), 3, 4, "deadTopic"));
    }

    @ParameterizedTest
    @MethodSource("retryTopicMaxRetries")
    void getRetryTopicMaxRetries(List<String> topics, int maxRetries, int retryCount, String expected) {
        assertThat(getNextTopic(topics, "deadTopic", maxRetries, retryCount)).isEqualTo(expected);
    }

    @ParameterizedTest
    @MethodSource("retryTopic")
    void getRetryTopic(List<String> topics, int maxRetries, int retryCount, String expected) {
        assertThat(getNextTopic(topics, "deadTopic", maxRetries, retryCount)).isEqualTo(expected);
    }
}
