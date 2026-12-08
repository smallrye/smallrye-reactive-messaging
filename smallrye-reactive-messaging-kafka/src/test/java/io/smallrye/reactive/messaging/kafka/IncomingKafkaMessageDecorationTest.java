package io.smallrye.reactive.messaging.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordBatchMetadata;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import io.smallrye.reactive.messaging.kafka.commit.KafkaCommitHandler;
import io.smallrye.reactive.messaging.kafka.commit.KafkaIgnoreCommit;
import io.smallrye.reactive.messaging.kafka.fault.KafkaFailureHandler;
import io.smallrye.reactive.messaging.kafka.impl.OrderedIncomingKafkaRecord;
import io.smallrye.reactive.messaging.providers.locals.LocalContextMetadata;
import io.vertx.core.Context;

class IncomingKafkaMessageDecorationTest {

    private final TopicPartition partition = new TopicPartition("topic", 1);
    private final ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 1, 2, "key", "value");
    private final KafkaIgnoreCommit commit = new KafkaIgnoreCommit();

    @Test
    void preservesRecordAndContextMetadata() {
        IncomingKafkaRecord<String, String> original = new IncomingKafkaRecord<>(record, "channel", 0, commit, null, false);
        LocalContextMetadata context = new LocalContextMetadata(mock(Context.class));
        original.injectMetadata(context);

        IncomingKafkaRecord<?, ?> decorated = (IncomingKafkaRecord<?, ?>) decorate(original);

        assertRecordData(decorated);
        assertThat(decorated.getContextMetadata()).containsSame(context);
        assertThat(decorated.getMetadata(IncomingKafkaRecordMetadata.class)).isPresent();
        decorated.injectMetadata(7);
        assertThat(decorated.getMetadata(Integer.class)).contains(7);
        assertThat(original.getMetadata(Integer.class)).isEmpty();

        IncomingKafkaRecord<?, ?> withoutMetadata = (IncomingKafkaRecord<?, ?>) decorated.withMetadata(Metadata.empty());
        assertThat(withoutMetadata.getMetadata()).isEmpty();
        assertThat(withoutMetadata.getContextMetadata()).isEmpty();
        assertThat(withoutMetadata.getMetadata(IncomingKafkaRecordMetadata.class)).isEmpty();
        assertRecordData(withoutMetadata);
        assertThat(decorated.getContextMetadata()).containsSame(context);
    }

    @Test
    void preservesBatchRecordsAndLatestOffsets() {
        ConsumerRecords<String, String> records = new ConsumerRecords<>(Map.of(partition, List.of(record)));
        IncomingKafkaRecordBatch<String, String> original = new IncomingKafkaRecordBatch<>(records, "channel", 0,
                commit, null, false, false);

        IncomingKafkaRecordBatch<?, ?> decorated = (IncomingKafkaRecordBatch<?, ?>) decorate(original);

        assertThat(decorated.getPayload()).isEqualTo(List.of("value"));
        assertThat(decorated.getRecords()).isSameAs(original.getRecords());
        assertThat(decorated.getLatestOffsetRecords()).isSameAs(original.getLatestOffsetRecords());
        assertThat(decorated.addMetadata(42).getPayload()).isSameAs(decorated.getPayload());
    }

    @Test
    void preservesShareGroupBatchRecordsOffsetsAndMetadata() {
        ConsumerRecords<String, String> records = new ConsumerRecords<>(Map.of(partition, List.of(record)));
        IncomingKafkaShareGroupRecordBatch<String, String> original = new IncomingKafkaShareGroupRecordBatch<>(records,
                "channel", commit, null, false);

        IncomingKafkaShareGroupRecordBatch<?, ?> decorated = (IncomingKafkaShareGroupRecordBatch<?, ?>) decorate(original);
        assertThat(decorated.getMetadata(IncomingKafkaRecordBatchMetadata.class).orElseThrow().getRecords()).isSameAs(records);
        assertThat(decorated.addMetadata(42).getPayload()).isSameAs(decorated.getPayload());

        LocalContextMetadata context = new LocalContextMetadata(mock(Context.class));
        Message<?> augmented = decorated.addMetadata(context);
        assertThat(augmented.getMetadata(LocalContextMetadata.class)).containsSame(context);
        assertThat(augmented.getMetadata(IncomingKafkaRecordBatchMetadata.class))
                .isEqualTo(decorated.getMetadata(IncomingKafkaRecordBatchMetadata.class));
        assertThat(decorated.getContextMetadata()).isEmpty();

        Message<?> withoutMetadata = augmented.withMetadata(Metadata.empty());
        Message<?> replacedMetadata = augmented.withMetadata(List.of(42));
        assertThat(withoutMetadata.getMetadata()).isEmpty();
        assertThat(replacedMetadata.getMetadata()).containsExactly(42);

        for (Message<?> copy : List.of(decorated, augmented, withoutMetadata, replacedMetadata)) {
            assertThat(copy).isExactlyInstanceOf(IncomingKafkaShareGroupRecordBatch.class);
            IncomingKafkaShareGroupRecordBatch<?, ?> batch = (IncomingKafkaShareGroupRecordBatch<?, ?>) copy;
            assertThat(batch.getPayload()).isEqualTo(List.of("value"));
            assertThat(batch.getRecords()).isSameAs(original.getRecords());
            assertThat(batch.getLatestOffsetRecords()).isSameAs(original.getLatestOffsetRecords());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void preservesShareGroupSettlementThroughBothWrappers(boolean acknowledged) {
        KafkaCommitHandler commitHandler = mock(KafkaCommitHandler.class);
        KafkaFailureHandler failureHandler = mock(KafkaFailureHandler.class);
        doReturn(Uni.createFrom().voidItem()).when(commitHandler).handle(any());
        doReturn(Uni.createFrom().voidItem()).when(failureHandler).handle(any(), any(), any());
        ConsumerRecord<String, String> next = new ConsumerRecord<>("topic", 1, 3, "key", "next");
        IncomingKafkaShareGroupRecordBatch<String, String> original = new IncomingKafkaShareGroupRecordBatch<>(
                new ConsumerRecords<>(Map.of(partition, List.of(record, next))), "channel", commitHandler, failureHandler,
                false);
        Throwable failure = new IllegalStateException("test");
        AtomicInteger acked = new AtomicInteger();
        AtomicInteger nacked = new AtomicInteger();
        Message<List<String>> withAck = original.withAckWithMetadata(metadata -> original.ack(metadata)
                .thenRun(acked::incrementAndGet));
        Message<List<String>> decorated = withAck.withNackWithMetadata((reason, metadata) -> withAck.nack(reason, metadata)
                .thenRun(nacked::incrementAndGet));
        assertThat(decorated).isExactlyInstanceOf(IncomingKafkaShareGroupRecordBatch.class);
        KafkaRecordBatch<?, ?> batch = (KafkaRecordBatch<?, ?>) decorated;
        assertThat(batch.getRecords()).isSameAs(original.getRecords());
        assertThat(batch.getPayload()).isEqualTo(List.of("value", "next"));
        assertThat(acked).hasValue(0);
        assertThat(nacked).hasValue(0);
        if (acknowledged) {
            decorated.ack().toCompletableFuture().join();
            assertThat(acked).hasValue(1);
            assertThat(nacked).hasValue(0);
            for (KafkaRecord<String, String> settled : original.getRecords()) {
                verify(commitHandler).handle(same((IncomingKafkaRecord<?, ?>) settled));
            }
            verify(commitHandler, times(2)).handle(any());
        } else {
            decorated.nack(failure).toCompletableFuture().join();
            assertThat(acked).hasValue(0);
            assertThat(nacked).hasValue(1);
            for (KafkaRecord<String, String> settled : original.getRecords()) {
                verify(failureHandler).handle(same((IncomingKafkaRecord<?, ?>) settled), same(failure),
                        same(original.getMetadata()));
            }
            verify(failureHandler, times(2)).handle(any(), same(failure), same(original.getMetadata()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void preservesOrderedPostProcessingThroughBothWrappers(boolean acknowledged) {
        KafkaFailureHandler failureHandler = mock(KafkaFailureHandler.class);
        doReturn(Uni.createFrom().voidItem()).when(failureHandler).handle(any(), any(), any());
        IncomingKafkaRecord<String, String> original = new IncomingKafkaRecord<>(record, "channel", 0, commit,
                failureHandler, false);
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger decoratorCompleted = new AtomicInteger();
        Message<String> ordered = new OrderedIncomingKafkaRecord<>(original, completed::incrementAndGet);

        Message<String> withAck = ordered.withAckWithMetadata(metadata -> ordered.ack(metadata)
                .thenRun(decoratorCompleted::incrementAndGet));
        Message<String> decorated = withAck.withNackWithMetadata((reason, metadata) -> withAck.nack(reason, metadata)
                .thenRun(decoratorCompleted::incrementAndGet));
        assertThat(decorated).isInstanceOf(IncomingKafkaRecord.class);
        assertThat(completed).hasValue(0);
        if (acknowledged) {
            decorated.ack().toCompletableFuture().join();
        } else {
            decorated.nack(new IllegalStateException("test")).toCompletableFuture().join();
        }
        assertThat(completed).hasValue(1);
        assertThat(decoratorCompleted).hasValue(1);
    }

    @Test
    void handlesNullCallbacksAndForwardsNullMetadata() {
        assertNullCallbacksAndMetadata(new IncomingKafkaRecord<>(record, "channel", 0, commit, null, false));
        assertNullCallbacksAndMetadata(new IncomingKafkaRecordBatch<>(new ConsumerRecords<>(Map.of(partition, List.of(record))),
                "channel", 0, commit, null, false, false));
        assertNullCallbacksAndMetadata(new IncomingKafkaShareGroupRecordBatch<>(
                new ConsumerRecords<>(Map.of(partition, List.of(record))), "channel", commit, null, false));
    }

    @Test
    void fallsBackToPlainGettersWhenMetadataAwareGettersReturnNull() {
        assertPlainGetterFallback(spy(new IncomingKafkaRecord<>(record, "channel", 0, commit, null, false)));
        assertPlainGetterFallback(spy(new IncomingKafkaRecordBatch<>(
                new ConsumerRecords<>(Map.of(partition, List.of(record))), "channel", 0, commit, null, false, false)));
        assertPlainGetterFallback(spy(new IncomingKafkaShareGroupRecordBatch<>(
                new ConsumerRecords<>(Map.of(partition, List.of(record))), "channel", commit, null, false)));
    }

    private static void assertRecordData(IncomingKafkaRecord<?, ?> record) {
        assertThat(record.getPayload()).isEqualTo("value");
        assertThat(record.getKey()).isEqualTo("key");
        assertThat(record.getTopic()).isEqualTo("topic");
        assertThat(record.getPartition()).isEqualTo(1);
        assertThat(record.getOffset()).isEqualTo(2);
    }

    private static <T> void assertNullCallbacksAndMetadata(Message<T> original) {
        CompletableFuture<Void> ack = new CompletableFuture<>();
        CompletableFuture<Void> nack = new CompletableFuture<>();
        Throwable failure = new IllegalStateException("test");
        Message<T> decorated = original.withAckWithMetadata(metadata -> {
            assertThat(metadata).isNull();
            return ack;
        }).withNackWithMetadata((reason, metadata) -> {
            assertThat(reason).isSameAs(failure);
            assertThat(metadata).isNull();
            return nack;
        });

        for (Message<T> withoutAck : List.of(decorated.withAck(null), decorated.withAckWithMetadata(null))) {
            assertThat(withoutAck).isExactlyInstanceOf(original.getClass());
            assertThat(withoutAck.ack(null).toCompletableFuture()).isCompletedWithValue(null);
            assertThat(withoutAck.nack(failure, null)).isSameAs(nack);
        }
        for (Message<T> withoutNack : List.of(decorated.withNack(null), decorated.withNackWithMetadata(null))) {
            assertThat(withoutNack).isExactlyInstanceOf(original.getClass());
            assertThat(withoutNack.ack(null)).isSameAs(ack);
            assertThat(withoutNack.nack(failure, null).toCompletableFuture()).isCompletedWithValue(null);
            assertThatIllegalArgumentException().isThrownBy(() -> withoutNack.nack(null));
        }
        assertThatIllegalArgumentException().isThrownBy(() -> decorated.nack(null, null));
    }

    private static <T> void assertPlainGetterFallback(Message<T> original) {
        CompletableFuture<Void> ack = new CompletableFuture<>();
        CompletableFuture<Void> nack = new CompletableFuture<>();
        Throwable failure = new IllegalStateException("test");
        doReturn(null).when(original).getAckWithMetadata();
        doReturn(null).when(original).getNackWithMetadata();
        Supplier<CompletionStage<Void>> plainAck = () -> ack;
        Function<Throwable, CompletionStage<Void>> plainNack = reason -> {
            assertThat(reason).isSameAs(failure);
            return nack;
        };
        doReturn(plainAck).when(original).getAck();
        doReturn(plainNack).when(original).getNack();

        assertThat(original.withNack(null).ack(null)).isSameAs(ack);
        assertThat(original.withAck(null).nack(failure, null)).isSameAs(nack);
        Message<T> withMetadata = original.withMetadata(Metadata.empty());
        assertThat(withMetadata.ack(null)).isSameAs(ack);
        assertThat(withMetadata.nack(failure, null)).isSameAs(nack);

        doReturn(null).when(original).getAck();
        doReturn(null).when(original).getNack();
        Message<T> withoutCallbacks = original.addMetadata("test");
        assertThat(withoutCallbacks.ack(null).toCompletableFuture()).isCompletedWithValue(null);
        assertThat(withoutCallbacks.nack(failure, null).toCompletableFuture()).isCompletedWithValue(null);
    }

    private static <T> Message<T> decorate(Message<T> original) {
        Metadata ackMetadata = Metadata.of("ack");
        Metadata nackMetadata = Metadata.of("nack");
        Throwable failure = new IllegalStateException("test");
        CompletableFuture<Void> acked = new CompletableFuture<>();
        CompletableFuture<Void> nacked = new CompletableFuture<>();

        Message<T> withAck = original.withAckWithMetadata(metadata -> {
            assertThat(metadata).isSameAs(ackMetadata);
            return acked;
        });
        assertThat(withAck).isExactlyInstanceOf(original.getClass());
        Message<T> withNack = withAck.withNackWithMetadata((reason, metadata) -> {
            assertThat(reason).isSameAs(failure);
            assertThat(metadata).isSameAs(nackMetadata);
            return nacked;
        });
        assertThat(withNack).isExactlyInstanceOf(original.getClass()).isNotSameAs(original);
        assertThat(withNack.getMetadata()).isSameAs(original.getMetadata());
        assertThat(withNack.ack(ackMetadata)).isSameAs(acked);
        assertThat(withNack.nack(failure, nackMetadata)).isSameAs(nacked);

        Message<T> withMetadata = withNack.addMetadata(42).withMetadata(withNack.getMetadata().with(43))
                .withMetadata((Iterable<Object>) withNack.getMetadata().with(44));
        assertThat(withMetadata).isExactlyInstanceOf(original.getClass());
        assertThat(withMetadata.getMetadata(Integer.class)).contains(44);
        assertThat(withMetadata.ack(ackMetadata)).isSameAs(acked);
        assertThat(withMetadata.nack(failure, nackMetadata)).isSameAs(nacked);

        Message<T> withoutMetadataCallbacks = withNack.withAck(() -> acked).withNack(reason -> nacked);
        assertThat(withoutMetadataCallbacks).isExactlyInstanceOf(original.getClass());
        assertThat(withoutMetadataCallbacks.ack()).isSameAs(acked);
        assertThat(withoutMetadataCallbacks.nack(failure)).isSameAs(nacked);
        return withNack;
    }
}
