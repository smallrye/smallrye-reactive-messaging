package io.smallrye.reactive.messaging.amqp.fault;

import static io.smallrye.reactive.messaging.amqp.i18n.AMQPLogging.log;

import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import jakarta.enterprise.context.ApplicationScoped;

import org.eclipse.microprofile.reactive.messaging.Metadata;

import io.smallrye.common.annotation.Identifier;
import io.smallrye.reactive.messaging.amqp.AmqpAcknowledgement;
import io.smallrye.reactive.messaging.amqp.AmqpConnectorIncomingConfiguration;
import io.smallrye.reactive.messaging.amqp.AmqpMessage;
import io.smallrye.reactive.messaging.amqp.ConnectionHolder;
import io.vertx.mutiny.core.Context;

/**
 * AMQP failure handler backing the built-in failure strategies.
 * The disposition and the fatal flag are resolved independently: each one set on the {@link AmqpAcknowledgement}
 * (from the nack metadata, then from the incoming message) wins over the channel failure strategy.
 */
public class AmqpDispositionFailureHandler implements AmqpFailureHandler {

    @ApplicationScoped
    @Identifier(Strategy.FAIL)
    public static class FailFactory implements AmqpFailureHandler.Factory {
        @Override
        public AmqpFailureHandler create(AmqpConnectorIncomingConfiguration config,
                BiConsumer<String, Throwable> reportFailure) {
            return new AmqpDispositionFailureHandler(config.getChannel(),
                    io.vertx.mutiny.amqp.AmqpMessage::rejected, true, log::nackedFailMessage, reportFailure);
        }
    }

    @ApplicationScoped
    @Identifier(Strategy.ACCEPT)
    public static class AcceptFactory implements AmqpFailureHandler.Factory {
        @Override
        public AmqpFailureHandler create(AmqpConnectorIncomingConfiguration config,
                BiConsumer<String, Throwable> reportFailure) {
            return new AmqpDispositionFailureHandler(config.getChannel(),
                    io.vertx.mutiny.amqp.AmqpMessage::accepted, false, log::nackedAcceptMessage, reportFailure);
        }
    }

    @ApplicationScoped
    @Identifier(Strategy.RELEASE)
    public static class ReleaseFactory implements AmqpFailureHandler.Factory {
        @Override
        public AmqpFailureHandler create(AmqpConnectorIncomingConfiguration config,
                BiConsumer<String, Throwable> reportFailure) {
            return new AmqpDispositionFailureHandler(config.getChannel(),
                    io.vertx.mutiny.amqp.AmqpMessage::released, false, log::nackedReleaseMessage, reportFailure);
        }
    }

    @ApplicationScoped
    @Identifier(Strategy.REJECT)
    public static class RejectFactory implements AmqpFailureHandler.Factory {
        @Override
        public AmqpFailureHandler create(AmqpConnectorIncomingConfiguration config,
                BiConsumer<String, Throwable> reportFailure) {
            return new AmqpDispositionFailureHandler(config.getChannel(),
                    io.vertx.mutiny.amqp.AmqpMessage::rejected, false, log::nackedIgnoreMessage, reportFailure);
        }
    }

    @ApplicationScoped
    @Identifier(Strategy.MODIFIED_FAILED)
    public static class ModifiedFailedFactory implements AmqpFailureHandler.Factory {
        @Override
        public AmqpFailureHandler create(AmqpConnectorIncomingConfiguration config,
                BiConsumer<String, Throwable> reportFailure) {
            return new AmqpDispositionFailureHandler(config.getChannel(),
                    m -> m.modified(true, false), false, log::nackedModifiedFailedMessage, reportFailure);
        }
    }

    @ApplicationScoped
    @Identifier(Strategy.MODIFIED_FAILED_UNDELIVERABLE_HERE)
    public static class ModifiedFailedUndeliverableHereFactory implements AmqpFailureHandler.Factory {
        @Override
        public AmqpFailureHandler create(AmqpConnectorIncomingConfiguration config,
                BiConsumer<String, Throwable> reportFailure) {
            return new AmqpDispositionFailureHandler(config.getChannel(),
                    m -> m.modified(true, true), false, log::nackedModifiedFailedMessageAndUndeliverableHere, reportFailure);
        }
    }

    private final String channel;
    private final Consumer<io.vertx.mutiny.amqp.AmqpMessage> defaultDisposition;
    private final boolean fatal;
    private final Consumer<String> logNack;
    private final BiConsumer<String, Throwable> reportFailure;

    public AmqpDispositionFailureHandler(String channel,
            Consumer<io.vertx.mutiny.amqp.AmqpMessage> defaultDisposition,
            boolean fatal,
            Consumer<String> logNack,
            BiConsumer<String, Throwable> reportFailure) {
        this.channel = channel;
        this.defaultDisposition = defaultDisposition;
        this.fatal = fatal;
        this.logNack = logNack;
        this.reportFailure = reportFailure;
    }

    @Override
    public <V> CompletionStage<Void> handle(AmqpMessage<V> msg, Context context, Throwable reason, Metadata metadata) {
        // the nack metadata (from derived messages or nack(reason, metadata)) wins over the incoming message one
        AmqpAcknowledgement ack = Optional.ofNullable(metadata)
                .flatMap(m -> m.get(AmqpAcknowledgement.class))
                .or(() -> msg.getMetadata(AmqpAcknowledgement.class))
                .orElse(null);
        Consumer<io.vertx.mutiny.amqp.AmqpMessage> disposition = ack != null && ack.getDisposition() != null
                ? ack.getDisposition()
                : defaultDisposition;
        boolean isFatal = ack != null && ack.getFatal() != null ? ack.getFatal() : fatal;

        if (ack != null && (ack.getDisposition() != null || ack.getFatal() != null)) {
            log.nackedWithOverriddenDisposition(channel, isFatal);
        } else {
            logNack.accept(channel);
        }
        if (isFatal) {
            reportFailure.accept(channel, reason);
            return ConnectionHolder.runOnContextAndReportFailure(context, msg, reason, disposition);
        }
        log.fullIgnoredFailure(reason);
        return ConnectionHolder.runOnContext(context, msg, disposition);
    }
}
