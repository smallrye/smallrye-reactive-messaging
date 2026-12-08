package io.smallrye.reactive.messaging.kafka;

import static java.util.Objects.requireNonNullElse;

import java.time.Instant;
import java.util.ArrayList;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;

import io.smallrye.reactive.messaging.ce.CloudEventMetadata;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import io.smallrye.reactive.messaging.kafka.commit.KafkaCommitHandler;
import io.smallrye.reactive.messaging.kafka.fault.KafkaFailureHandler;
import io.smallrye.reactive.messaging.kafka.impl.KafkaRecordHelper;
import io.smallrye.reactive.messaging.kafka.impl.ce.KafkaCloudEventHelper;
import io.smallrye.reactive.messaging.providers.MetadataInjectableMessage;
import io.smallrye.reactive.messaging.providers.locals.ContextAwareMessage;

public class IncomingKafkaRecord<K, T> implements KafkaRecord<K, T>, MetadataInjectableMessage<T> {

    private volatile Metadata metadata;
    private final IncomingKafkaRecordMetadata<K, T> kafkaMetadata;
    private final KafkaCommitHandler commitHandler;
    private final KafkaFailureHandler onNack;
    private final T payload;
    private final Function<Metadata, CompletionStage<Void>> ack;
    private final BiFunction<Throwable, Metadata, CompletionStage<Void>> nack;

    public IncomingKafkaRecord(IncomingKafkaRecord<K, T> that) {
        this(that, that.payload, that.metadata, that.ack, that.nack);
    }

    private IncomingKafkaRecord(IncomingKafkaRecord<K, T> that, T payload, Metadata metadata,
            Function<Metadata, CompletionStage<Void>> ack,
            BiFunction<Throwable, Metadata, CompletionStage<Void>> nack) {
        this.metadata = metadata;
        this.kafkaMetadata = that.kafkaMetadata;
        this.commitHandler = that.commitHandler;
        this.onNack = that.onNack;
        this.payload = payload;
        this.ack = ack;
        this.nack = nack;
    }

    @Deprecated(forRemoval = true)
    public IncomingKafkaRecord(ConsumerRecord<K, T> record,
            String channel,
            int index,
            KafkaCommitHandler commitHandler,
            KafkaFailureHandler onNack,
            boolean cloudEventEnabled,
            boolean tracingEnabled) {
        this(record, channel, index, commitHandler, onNack, cloudEventEnabled);
    }

    public IncomingKafkaRecord(ConsumerRecord<K, T> record,
            String channel,
            int index,
            KafkaCommitHandler commitHandler,
            KafkaFailureHandler onNack,
            boolean cloudEventEnabled) {
        this.commitHandler = commitHandler;
        this.ack = null;
        this.nack = null;
        int generationId = KafkaRecordHelper.extractGenerationIdFrom(record);
        this.kafkaMetadata = new IncomingKafkaRecordMetadata<>(record, channel, index, generationId);

        ArrayList<Object> meta = new ArrayList<>();
        meta.add(this.kafkaMetadata);
        T payload = null;
        boolean payloadSet = false;
        if (cloudEventEnabled) {
            // Cloud Event detection
            KafkaCloudEventHelper.CloudEventMode mode = KafkaCloudEventHelper.getCloudEventMode(record.headers());
            switch (mode) {
                case NOT_A_CLOUD_EVENT:
                    break;
                case STRUCTURED:
                    if (record.value() != null) {
                        CloudEventMetadata<T> event = KafkaCloudEventHelper
                                .createFromStructuredCloudEvent(record);
                        meta.add(event);
                        payloadSet = true;
                        payload = event.getData();
                    }
                    break;
                case BINARY:
                    meta.add(KafkaCloudEventHelper.createFromBinaryCloudEvent(record));
                    break;
            }
        }

        this.metadata = ContextAwareMessage.captureContextMetadata(meta);
        this.onNack = onNack;
        if (payload == null && !payloadSet) {
            this.payload = record.value();
        } else {
            this.payload = payload;
        }
    }

    @Override
    public T getPayload() {
        return payload;
    }

    @Override
    public K getKey() {
        return kafkaMetadata.getKey();
    }

    @Override
    public String getTopic() {
        return kafkaMetadata.getTopic();
    }

    @Override
    public int getPartition() {
        return kafkaMetadata.getPartition();
    }

    @Override
    public Instant getTimestamp() {
        return kafkaMetadata.getTimestamp();
    }

    @Override
    public Headers getHeaders() {
        return kafkaMetadata.getHeaders();
    }

    public long getOffset() {
        return kafkaMetadata.getOffset();
    }

    public int getConsumerGroupGenerationId() {
        return kafkaMetadata.getConsumerGroupGenerationId();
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
        return commitHandler.handle(this).subscribeAsCompletionStage();
    }

    @Override
    public CompletionStage<Void> nack(Throwable reason, Metadata metadata) {
        if (nack != null) {
            if (reason == null) {
                throw new IllegalArgumentException("The reason must not be `null`");
            }
            return nack.apply(reason, metadata);
        }
        return onNack.handle(this, reason, metadata).subscribeAsCompletionStage();
    }

    @Override
    public Message<T> withAck(Supplier<CompletionStage<Void>> supplier) {
        return copyWithAck(supplier == null ? EMPTY_ACK : metadata -> supplier.get());
    }

    @Override
    public Message<T> withAckWithMetadata(Function<Metadata, CompletionStage<Void>> ack) {
        return copyWithAck(requireNonNullElse(ack, EMPTY_ACK));
    }

    private IncomingKafkaRecord<K, T> copyWithAck(Function<Metadata, CompletionStage<Void>> ack) {
        return new IncomingKafkaRecord<>(this, getPayload(), requireNonNullElse(getMetadata(), Metadata.empty()), ack,
                wrapNack());
    }

    @Override
    public Message<T> withNack(Function<Throwable, CompletionStage<Void>> nack) {
        return copyWithNack(nack == null ? EMPTY_NACK : (reason, metadata) -> nack.apply(reason));
    }

    @Override
    public Message<T> withNackWithMetadata(BiFunction<Throwable, Metadata, CompletionStage<Void>> nack) {
        return copyWithNack(requireNonNullElse(nack, EMPTY_NACK));
    }

    private IncomingKafkaRecord<K, T> copyWithNack(BiFunction<Throwable, Metadata, CompletionStage<Void>> nack) {
        return new IncomingKafkaRecord<>(this, getPayload(), requireNonNullElse(getMetadata(), Metadata.empty()), wrapAck(),
                nack);
    }

    @Override
    public Message<T> withMetadata(Iterable<Object> metadata) {
        return copyWithMetadata(Metadata.from(metadata));
    }

    @Override
    public Message<T> withMetadata(Metadata metadata) {
        return copyWithMetadata(Metadata.from(metadata));
    }

    @Override
    public Message<T> addMetadata(Object metadata) {
        return copyWithMetadata(getMetadata().with(metadata));
    }

    private IncomingKafkaRecord<K, T> copyWithMetadata(Metadata metadata) {
        return new IncomingKafkaRecord<>(this, getPayload(), metadata, wrapAck(), wrapNack());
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

    @Override
    public synchronized void injectMetadata(Object metadata) {
        this.metadata = this.metadata.with(metadata);
    }

}
