package io.smallrye.reactive.messaging.pulsar;

import static io.smallrye.reactive.messaging.pulsar.i18n.PulsarLogging.log;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import jakarta.enterprise.inject.Instance;

import org.apache.pulsar.client.api.*;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.schema.AvroSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericAvroSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericJsonSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericProtobufNativeSchema;
import org.eclipse.microprofile.reactive.messaging.Message;

import io.opentelemetry.api.OpenTelemetry;
import io.smallrye.mutiny.Multi;
import io.smallrye.reactive.messaging.health.HealthReport;
import io.smallrye.reactive.messaging.pulsar.tracing.PulsarOpenTelemetryInstrumenter;
import io.smallrye.reactive.messaging.pulsar.tracing.PulsarTrace;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.internal.VertxInternal;
import io.vertx.mutiny.core.Vertx;

public class PulsarIncomingChannel<T> {

    private final Consumer<T> consumer;
    private final Flow.Publisher<? extends Message<?>> publisher;
    private final String channel;
    private final PulsarAckHandler ackHandler;
    private final PulsarFailureHandler failureHandler;

    /**
     * This field captures the event loop context.
     * Using {@code ContextInternal} to distinguish it from {@code io.vertx.core.Context}.
     */
    private final ContextInternal context;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final List<Throwable> failures = new ArrayList<>();

    private final boolean healthEnabled;

    private final boolean tracingEnabled;

    private final PulsarOpenTelemetryInstrumenter instrumenter;

    public PulsarIncomingChannel(PulsarClient client, Vertx vertx, Schema<T> schema,
            PulsarAckHandler.Factory ackHandlerFactory,
            PulsarFailureHandler.Factory failureHandlerFactory,
            PulsarConnectorIncomingConfiguration ic,
            ConfigResolver configResolver,
            Instance<OpenTelemetry> openTelemetryInstance) throws PulsarClientException {
        this.channel = ic.getChannel();
        this.healthEnabled = ic.getHealthEnabled();
        this.tracingEnabled = ic.getTracingEnabled();
        ConsumerConfigurationData<?> conf = configResolver.getConsumerConf(ic);
        if (conf.getSubscriptionName() == null) {
            String s = UUID.randomUUID().toString();
            log.noSubscriptionName(s);
            conf.setSubscriptionName(s);
        }
        if (!hasTopicConfig(conf)) {
            conf.setTopicNames(Arrays.stream(ic.getTopic().orElse(channel).split(",")).collect(Collectors.toSet()));
        }
        if (conf.getConsumerName() == null) {
            conf.setConsumerName(channel);
        }
        ConsumerBuilder<T> builder = configResolver.configure(client.newConsumer(schema), ic, conf);
        this.consumer = builder.subscribe();
        log.createdConsumerWithConfig(channel, SchemaResolver.getSchemaName(schema), configResolver.getConfig(builder));
        this.ackHandler = ackHandlerFactory.create(consumer, ic);
        this.failureHandler = failureHandlerFactory.create(consumer, ic, this::reportFailure);
        this.context = ((VertxInternal) vertx.getDelegate()).createEventLoopContext();
        if (!ic.getBatchReceive()) {
            Multi<PulsarIncomingMessage<T>> receiveMulti = Multi.createBy().repeating()
                    .completionStage(consumer::receiveAsync)
                    .until(m -> closed.get())
                    .plug(msgMulti -> {
                        // Calling getValue on the pulsar-client-internal thread to make sure the SchemaInfo is fetched
                        if (schemaRequiresBlockingFetch(schema)) {
                            return msgMulti.onItem().invoke(PulsarIncomingChannel::prefetchSchemaInfo);
                        } else {
                            return msgMulti;
                        }
                    })
                    .emitOn(command -> context.runOnContext(event -> command.run()))
                    .onItem().transform(message -> new PulsarIncomingMessage<>(message, ackHandler, failureHandler))
                    .onFailure(throwable -> isEndOfStream(client, throwable)).recoverWithCompletion()
                    .onFailure().invoke(failure -> {
                        log.failedToReceiveFromConsumer(channel, failure);
                        reportFailure(failure, false);
                    });
            if (tracingEnabled) {
                receiveMulti = receiveMulti.onItem().invoke(this::incomingTrace);
            }
            this.publisher = receiveMulti;
        } else {
            Multi<PulsarIncomingBatchMessage<T>> batchReceiveMulti = Multi.createBy().repeating()
                    .completionStage(consumer::batchReceiveAsync)
                    .until(m -> closed.get())
                    .filter(m -> m.size() > 0)
                    .plug(msgMulti -> {
                        // Calling getValue on the pulsar-client-internal thread to make sure the SchemaInfo is fetched
                        if (schemaRequiresBlockingFetch(schema)) {
                            return msgMulti.onItem().invoke(msg -> msg.forEach(org.apache.pulsar.client.api.Message::getValue));
                        } else {
                            return msgMulti;
                        }
                    })
                    .emitOn(command -> context.runOnContext(event -> command.run()))
                    .onItem().transform(m -> new PulsarIncomingBatchMessage<>(m, ackHandler, failureHandler))
                    .onFailure(throwable -> isEndOfStream(client, throwable)).recoverWithCompletion()
                    .onFailure().invoke(failure -> {
                        log.failedToReceiveFromConsumer(channel, failure);
                        reportFailure(failure, false);
                    });
            if (tracingEnabled) {
                batchReceiveMulti = batchReceiveMulti.onItem().invoke(this::incomingBatchTrace);
            }
            this.publisher = batchReceiveMulti;
        }

        if (tracingEnabled) {
            instrumenter = PulsarOpenTelemetryInstrumenter.createForSource(openTelemetryInstance);
        } else {
            instrumenter = null;
        }
    }

    /**
     * Decodes the message to fetch the schema info on the pulsar-client-internal thread.
     * A payload that cannot be decoded must not fail the stream here: the failure is raised again when the payload is
     * read, where the message is nacked and handled by the failure strategy.
     */
    private static void prefetchSchemaInfo(org.apache.pulsar.client.api.Message<?> message) {
        try {
            message.getValue();
        } catch (SchemaSerializationException e) {
            log.debugf(e, "Unable to decode the payload of message %s, the failure is reported when the payload is read",
                    message.getMessageId());
        }
    }

    private static <T> boolean schemaRequiresBlockingFetch(Schema<T> schema) {
        return schema.requireFetchingSchemaInfo()
                || schema instanceof AvroSchema
                || schema instanceof GenericAvroSchema
                || schema instanceof GenericJsonSchema
                || schema instanceof GenericProtobufNativeSchema;
    }

    public void incomingTrace(PulsarMessage<T> pulsarMessage) {
        PulsarIncomingMessageMetadata metadata = pulsarMessage.getMetadata(PulsarIncomingMessageMetadata.class).get();
        instrumenter.traceIncoming(pulsarMessage, new PulsarTrace.Builder()
                .withConsumerName(consumer.getConsumerName())
                .withMessage(metadata.getMessage())
                .build());
    }

    public void incomingBatchTrace(PulsarIncomingBatchMessage<T> pulsarMessage) {
        for (PulsarMessage<T> message : pulsarMessage.getMessages()) {
            incomingTrace(message);
        }
    }

    private boolean isEndOfStream(PulsarClient client, Throwable throwable) {
        if (closed.get()) {
            return true;
        } else if (consumer.hasReachedEndOfTopic()) {
            log.consumerReachedEndOfTopic(channel);
            return true;
        } else if (client.isClosed()) {
            log.clientClosed(channel, throwable);
            return true;
        }
        return false;
    }

    static boolean hasTopicConfig(ConsumerConfigurationData<?> conf) {
        return conf.getTopicsPattern() != null
                || (conf.getTopicNames() != null && !conf.getTopicNames().isEmpty());
    }

    public Flow.Publisher<? extends Message<?>> getPublisher() {
        return publisher;
    }

    public String getChannel() {
        return channel;
    }

    public Consumer<T> getConsumer() {
        return consumer;
    }

    public CompletableFuture<Void> closeAsync() {
        closed.set(true);
        return consumer.closeAsync();
    }

    public void close() {
        closed.set(true);
        try {
            consumer.close();
        } catch (PulsarClientException e) {
            log.unableToCloseConsumer(e);
        }
    }

    public synchronized void reportFailure(Throwable failure, boolean fatal) {
        // Don't keep all the failures, there are only there for reporting.
        if (failures.size() == 10) {
            failures.remove(0);
        }
        failures.add(failure);

        if (fatal) {
            close();
        }
    }

    public void isStarted(HealthReport.HealthReportBuilder builder) {
        if (healthEnabled) {
            builder.add(channel, consumer.isConnected());
        }
    }

    public void isReady(HealthReport.HealthReportBuilder builder) {
        isStarted(builder);
    }

    public void isAlive(HealthReport.HealthReportBuilder builder) {
        if (healthEnabled) {
            List<Throwable> actualFailures;
            synchronized (this) {
                actualFailures = new ArrayList<>(failures);
            }
            if (!actualFailures.isEmpty()) {
                builder.add(channel, false,
                        actualFailures.stream().map(Throwable::getMessage).collect(Collectors.joining()));
            } else {
                builder.add(channel, true);
            }
        }

    }
}
