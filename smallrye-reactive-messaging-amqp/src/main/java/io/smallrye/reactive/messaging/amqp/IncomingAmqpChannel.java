package io.smallrye.reactive.messaging.amqp;

import static io.smallrye.reactive.messaging.amqp.ChannelUtils.getClientCapabilities;
import static io.smallrye.reactive.messaging.amqp.i18n.AMQPExceptions.ex;
import static io.smallrye.reactive.messaging.amqp.i18n.AMQPLogging.log;
import static java.time.Duration.ofSeconds;

import java.util.Locale;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

import jakarta.enterprise.inject.Instance;

import org.eclipse.microprofile.reactive.messaging.Message;

import io.opentelemetry.api.OpenTelemetry;
import io.smallrye.common.annotation.Identifier;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.smallrye.mutiny.operators.multi.processors.BroadcastProcessor;
import io.smallrye.reactive.messaging.amqp.cbs.CbsTokenManager;
import io.smallrye.reactive.messaging.amqp.fault.AmqpFailureHandler;
import io.smallrye.reactive.messaging.amqp.tracing.AmqpOpenTelemetryInstrumenter;
import io.smallrye.reactive.messaging.providers.helpers.VertxContext;
import io.vertx.amqp.AmqpReceiverOptions;
import io.vertx.core.internal.VertxInternal;
import io.vertx.mutiny.amqp.AmqpReceiver;
import io.vertx.mutiny.core.Context;
import io.vertx.mutiny.core.Vertx;

public class IncomingAmqpChannel {

    /**
     * The default number of items requested by {@code Multi.createBy().merging()}.
     */
    private static final int DEFAULT_MERGE_REQUESTS = 128;

    private final AmqpOpenTelemetryInstrumenter amqpInstrumenter;
    private final Multi<? extends Message<?>> multi;
    private final AtomicBoolean opened;
    private final ConnectionHolder holder;
    private final boolean healthEnabled;
    private volatile String resolvedAddress;

    public IncomingAmqpChannel(AmqpConnectorIncomingConfiguration ic, AmqpClientHolder clientHolder, Vertx vertx,
            CbsTokenManager cbsTokenManager,
            Instance<OpenTelemetry> openTelemetryInstance,
            Instance<AmqpFailureHandler.Factory> failureHandlerFactories,
            BiConsumer<String, Throwable> reportFailure) {
        this(ic, clientHolder.getOrCreateConnectionHolder(cbsTokenManager, ic, vertx,
                Context.newInstance(((VertxInternal) vertx.getDelegate()).createEventLoopContext())),
                openTelemetryInstance, failureHandlerFactories, reportFailure);
    }

    public IncomingAmqpChannel(AmqpConnectorIncomingConfiguration ic, ConnectionHolder holder,
            Instance<OpenTelemetry> openTelemetryInstance,
            Instance<AmqpFailureHandler.Factory> failureHandlerFactories,
            BiConsumer<String, Throwable> reportFailure) {
        this.opened = new AtomicBoolean(false);
        this.healthEnabled = ic.getHealthEnabled();

        String channel = ic.getChannel();
        String address = ic.getAddress().orElse(channel);
        boolean broadcast = ic.getBroadcast();
        String link = ic.getLinkName().orElse(channel);
        boolean cloudEvents = ic.getCloudEvents();
        boolean tracing = ic.getTracingEnabled();
        this.holder = holder;

        this.resolvedAddress = address;

        AmqpReceiverOptions options = new AmqpReceiverOptions()
                .setAutoAcknowledgement(ic.getAutoAcknowledgement())
                .setDurable(ic.getDurable())
                .setMaxBufferedMessages(ic.getInitialCredits())
                .setLinkName(link)
                .setCapabilities(getClientCapabilities(ic))
                .setSelector(ic.getSelector().orElse(null));

        ic.getQos().ifPresent(options::setQos);

        if (ic.getTracingEnabled()) {
            amqpInstrumenter = AmqpOpenTelemetryInstrumenter.createForConnector(openTelemetryInstance);
        } else {
            amqpInstrumenter = null;
        }

        AmqpFailureHandler onNack = createFailureHandler(ic, failureHandlerFactories, reportFailure);
        Integer interval = ic.getRetryOnFailInterval();
        Integer attempts = ic.getRetryOnFailAttempts();
        multi = holder.getOrEstablishConnection()
                .onItem().transformToUni(connection -> connection.createReceiver(address, options))
                .onItem().invoke(r -> {
                    opened.set(true);
                    resolvedAddress = r.address();
                })
                .onItem().transformToMulti(r -> getStreamOfMessages(r, holder, channel, onNack,
                        cloudEvents, tracing, ic.getInitialCredits()))
                // Retry on failure.
                .onFailure().invoke(log::retrieveMessagesRetrying)
                .onFailure().retry().withBackOff(ofSeconds(1), ofSeconds(interval)).atMost(attempts)
                .onFailure().invoke(t -> {
                    opened.set(false);
                    log.retrieveMessagesNoMoreRetrying(t);
                }).plug(m -> broadcast ? m.broadcast().toAllSubscribers() : m);

    }

    public boolean isOpen() {
        return opened.get();
    }

    public ConnectionHolder getHolder() {
        return holder;
    }

    public Flow.Publisher<? extends Message<?>> getPublisher() {
        return multi;
    }

    public String getResolvedAddress() {
        return resolvedAddress;
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Multi<? extends Message<?>> getStreamOfMessages(AmqpReceiver receiver,
            ConnectionHolder holder,
            String channel,
            AmqpFailureHandler onNack,
            boolean cloudEventEnabled,
            Boolean tracingEnabled,
            int initialCredits) {
        log.receiverListeningAddress(resolvedAddress);

        // The processor is used to inject AMQP Connection failure in the stream and trigger a retry.
        BroadcastProcessor processor = BroadcastProcessor.create();
        receiver.exceptionHandler(t -> {
            log.receiverError(t);
            processor.onError(t);
        });
        holder.onFailure(processor::onError);

        // emitOn and merging request messages upfront, independently of the downstream demand.
        // Bound these requests by the initial credits, so the channel does not hold many more unsettled messages.
        // A non-positive value makes the receiver use its default credits, so keep the defaults here too.
        int bufferSize = initialCredits > 0
                ? Math.min(initialCredits, Infrastructure.getBufferSizeS())
                : Infrastructure.getBufferSizeS();
        int mergeRequests = initialCredits > 0
                ? Math.min(initialCredits, DEFAULT_MERGE_REQUESTS)
                : DEFAULT_MERGE_REQUESTS;

        return Multi.createFrom().deferred(
                () -> {
                    Multi<Message<?>> stream = receiver.toMulti()
                            .emitOn(c -> VertxContext.runOnContext(holder.getContext().getDelegate(), c), bufferSize)
                            .onItem().transformToUniAndConcatenate(m -> {
                                try {
                                    return Uni.createFrom().item(new AmqpMessage<>(m, holder.getContext(), onNack,
                                            cloudEventEnabled, tracingEnabled));
                                } catch (Exception e) {
                                    log.unableToCreateMessage(channel, e);
                                    return Uni.createFrom().nullItem();
                                }
                            });

                    if (tracingEnabled) {
                        stream = stream.onItem()
                                .transform(m -> amqpInstrumenter.traceIncoming(m, (AmqpMessage<?>) m));
                    }

                    return Multi.createBy().merging().withRequests(mergeRequests).streams(stream, processor);
                });
    }

    private AmqpFailureHandler createFailureHandler(AmqpConnectorIncomingConfiguration config,
            Instance<AmqpFailureHandler.Factory> failureHandlerFactories,
            BiConsumer<String, Throwable> reportFailure) {
        String strategy = config.getFailureStrategy();
        Instance<AmqpFailureHandler.Factory> instance = failureHandlerFactories.select(Identifier.Literal.of(strategy));
        if (!instance.isResolvable()) {
            // built-in strategies used to be case-insensitive
            instance = failureHandlerFactories.select(Identifier.Literal.of(strategy.toLowerCase(Locale.ROOT)));
        }
        if (instance.isResolvable()) {
            return instance.get().create(config, reportFailure);
        }
        throw ex.illegalArgumentUnknownFailureStrategy(strategy);
    }

    public Uni<Boolean> isConnected() {
        return holder.isConnected();
    }

    public long getHealthTimeout() {
        return holder.getHealthTimeout();
    }

    public boolean isHealthEnabled() {
        return healthEnabled;
    }

    public void close() {
        opened.set(false);
    }
}
