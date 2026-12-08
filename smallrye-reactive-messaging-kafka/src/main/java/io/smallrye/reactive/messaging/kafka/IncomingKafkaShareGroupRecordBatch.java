package io.smallrye.reactive.messaging.kafka;

import static io.smallrye.reactive.messaging.providers.locals.ContextAwareMessage.captureContextMetadata;
import static java.util.Objects.requireNonNullElse;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;

import io.smallrye.mutiny.Multi;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordBatchMetadata;
import io.smallrye.reactive.messaging.kafka.commit.KafkaCommitHandler;
import io.smallrye.reactive.messaging.kafka.fault.KafkaFailureHandler;

public class IncomingKafkaShareGroupRecordBatch<K, T> implements KafkaRecordBatch<K, T> {

    private final Metadata metadata;
    private final List<KafkaRecord<K, T>> incomingRecords;
    private final Map<TopicPartition, KafkaRecord<K, T>> latestOffsetRecords;
    private final Function<Metadata, CompletionStage<Void>> ack;
    private final BiFunction<Throwable, Metadata, CompletionStage<Void>> nack;
    private final List<T> decoratedPayload;

    private IncomingKafkaShareGroupRecordBatch(IncomingKafkaShareGroupRecordBatch<K, T> that, Metadata metadata,
            Function<Metadata, CompletionStage<Void>> ack,
            BiFunction<Throwable, Metadata, CompletionStage<Void>> nack) {
        this.decoratedPayload = that.getPayload();
        this.metadata = metadata;
        this.incomingRecords = that.incomingRecords;
        this.latestOffsetRecords = that.latestOffsetRecords;
        this.ack = ack;
        this.nack = nack;
    }

    public IncomingKafkaShareGroupRecordBatch(ConsumerRecords<K, T> records, String channel,
            KafkaCommitHandler commitHandler,
            KafkaFailureHandler onNack, boolean cloudEventEnabled) {
        this.ack = null;
        this.nack = null;
        this.decoratedPayload = null;
        List<IncomingKafkaRecord<K, T>> incomingRecords = new ArrayList<>();
        Map<TopicPartition, IncomingKafkaRecord<K, T>> latestOffsetRecords = new HashMap<>();
        for (TopicPartition partition : records.partitions()) {
            for (ConsumerRecord<K, T> record : records.records(partition)) {
                IncomingKafkaRecord<K, T> rec = new IncomingKafkaRecord<>(record, channel, -1, commitHandler, onNack,
                        cloudEventEnabled);
                incomingRecords.add(rec);
                latestOffsetRecords.put(partition, rec);
            }
        }
        this.incomingRecords = Collections.unmodifiableList(incomingRecords);
        this.latestOffsetRecords = Collections.unmodifiableMap(latestOffsetRecords);
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        int generationId = -1;
        for (var entry : latestOffsetRecords.entrySet()) {
            generationId = entry.getValue().getConsumerGroupGenerationId();
            offsets.put(entry.getKey(), new OffsetAndMetadata(entry.getValue().getOffset()));
        }
        // This is safe because the IncomingKafkaRecord is Message
        List<Message<?>> batchedRecords = (List<Message<?>>) (List) this.incomingRecords;
        this.metadata = captureContextMetadata(
                new IncomingKafkaRecordBatchMetadata<>(records, batchedRecords, channel, -1, offsets, generationId));
    }

    @Override
    public List<T> getPayload() {
        if (decoratedPayload != null) {
            return decoratedPayload;
        }
        return this.incomingRecords.stream().map(KafkaRecord::getPayload).collect(Collectors.toList());
    }

    @Override
    public List<KafkaRecord<K, T>> getRecords() {
        return this.incomingRecords;
    }

    @Override
    public Iterator<KafkaRecord<K, T>> iterator() {
        return this.getRecords().iterator();
    }

    @Override
    public Map<TopicPartition, KafkaRecord<K, T>> getLatestOffsetRecords() {
        return this.latestOffsetRecords;
    }

    @Override
    public Metadata getMetadata() {
        return metadata;
    }

    @Override
    public Function<Metadata, CompletionStage<Void>> getAckWithMetadata() {
        return this::ack;
    }

    @Override
    public BiFunction<Throwable, Metadata, CompletionStage<Void>> getNackWithMetadata() {
        return this::nack;
    }

    @Override
    public CompletionStage<Void> ack(Metadata metadata) {
        if (ack != null) {
            return ack.apply(metadata);
        }
        // Ack all records individually, not just the latest per partition.
        // Share groups require each record to be acknowledged individually.
        // For regular consumers, this is safe as committing all offsets
        // results in the same effective committed offset.
        return Multi.createBy().concatenating().collectFailures()
                .streams(this.incomingRecords.stream()
                        .map(record -> Multi.createFrom().completionStage(record.ack(metadata)))
                        .collect(Collectors.toList()))
                .toUni().subscribeAsCompletionStage();
    }

    @Override
    public CompletionStage<Void> nack(Throwable reason, Metadata metadata) {
        if (nack != null) {
            if (reason == null) {
                throw new IllegalArgumentException("The reason must not be `null`");
            }
            return nack.apply(reason, metadata);
        }
        return Multi.createBy().concatenating().collectFailures()
                .streams(this.incomingRecords.stream()
                        .map(record -> Multi.createFrom().completionStage(() -> record.nack(reason, metadata)))
                        .collect(Collectors.toList()))
                .toUni().subscribeAsCompletionStage();
    }

    @Override
    public Message<List<T>> withAck(Supplier<CompletionStage<Void>> supplier) {
        return copyWithAck(supplier == null ? EMPTY_ACK : metadata -> supplier.get());
    }

    @Override
    public Message<List<T>> withAckWithMetadata(Function<Metadata, CompletionStage<Void>> ack) {
        return copyWithAck(requireNonNullElse(ack, EMPTY_ACK));
    }

    private IncomingKafkaShareGroupRecordBatch<K, T> copyWithAck(Function<Metadata, CompletionStage<Void>> ack) {
        return new IncomingKafkaShareGroupRecordBatch<>(this, requireNonNullElse(getMetadata(), Metadata.empty()), ack,
                wrapNack());
    }

    @Override
    public Message<List<T>> withNack(Function<Throwable, CompletionStage<Void>> nack) {
        return copyWithNack(nack == null ? EMPTY_NACK : (reason, metadata) -> nack.apply(reason));
    }

    @Override
    public Message<List<T>> withNackWithMetadata(BiFunction<Throwable, Metadata, CompletionStage<Void>> nack) {
        return copyWithNack(requireNonNullElse(nack, EMPTY_NACK));
    }

    private IncomingKafkaShareGroupRecordBatch<K, T> copyWithNack(BiFunction<Throwable, Metadata, CompletionStage<Void>> nack) {
        return new IncomingKafkaShareGroupRecordBatch<>(this, requireNonNullElse(getMetadata(), Metadata.empty()), wrapAck(),
                nack);
    }

    @Override
    public Message<List<T>> withMetadata(Iterable<Object> metadata) {
        return copyWithMetadata(Metadata.from(metadata));
    }

    @Override
    public Message<List<T>> withMetadata(Metadata metadata) {
        return copyWithMetadata(Metadata.from(metadata));
    }

    @Override
    public Message<List<T>> addMetadata(Object metadata) {
        return copyWithMetadata(getMetadata().with(metadata));
    }

    private IncomingKafkaShareGroupRecordBatch<K, T> copyWithMetadata(Metadata metadata) {
        return new IncomingKafkaShareGroupRecordBatch<>(this, metadata, wrapAck(), wrapNack());
    }

    private Function<Metadata, CompletionStage<Void>> wrapAck() {
        var ackWithMetadata = getAckWithMetadata();
        if (ackWithMetadata != null) {
            return ackWithMetadata;
        }
        var plainAck = getAck();
        return plainAck == null ? EMPTY_ACK : metadata -> plainAck.get();
    }

    private BiFunction<Throwable, Metadata, CompletionStage<Void>> wrapNack() {
        var nackWithMetadata = getNackWithMetadata();
        if (nackWithMetadata != null) {
            return nackWithMetadata;
        }
        var plainNack = getNack();
        return plainNack == null ? EMPTY_NACK : (reason, metadata) -> plainNack.apply(reason);
    }
}
