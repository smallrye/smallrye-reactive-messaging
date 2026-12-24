package io.smallrye.reactive.messaging.kafka.impl;

import static io.smallrye.reactive.messaging.kafka.i18n.KafkaLogging.log;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

import org.eclipse.microprofile.reactive.messaging.Metadata;

import io.smallrye.reactive.messaging.kafka.IncomingKafkaRecord;

/**
 * A wrapper around IncomingKafkaRecord that executes a completion handler after ack/nack.
 * Used for ordered processing to signal when a record has been fully processed.
 * The handler runs at most once per record: failure handlers can acknowledge the record while handling its nack.
 */
public class OrderedIncomingKafkaRecord<K, T> extends IncomingKafkaRecord<K, T> {

    private final Runnable postProcessing;
    private final AtomicBoolean processed = new AtomicBoolean();

    public OrderedIncomingKafkaRecord(IncomingKafkaRecord<K, T> delegate, Runnable postProcessing) {
        super(delegate);
        this.postProcessing = postProcessing;
    }

    @Override
    public CompletionStage<Void> ack(Metadata metadata) {
        return super.ack(metadata).whenComplete((ignored, failure) -> runPostProcessing());
    }

    @Override
    public CompletionStage<Void> nack(Throwable reason, Metadata metadata) {
        return super.nack(reason, metadata).whenComplete((ignored, failure) -> runPostProcessing());
    }

    private void runPostProcessing() {
        if (!processed.compareAndSet(false, true)) {
            return;
        }
        try {
            postProcessing.run();
        } catch (Exception e) {
            log.debugf(e, "An exception was thrown while completing ordered Kafka record post-processing");
        }
    }

}
