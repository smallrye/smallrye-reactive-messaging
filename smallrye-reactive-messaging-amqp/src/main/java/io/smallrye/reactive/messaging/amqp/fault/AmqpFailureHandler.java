package io.smallrye.reactive.messaging.amqp.fault;

import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;

import org.eclipse.microprofile.reactive.messaging.Metadata;

import io.smallrye.common.annotation.Experimental;
import io.smallrye.reactive.messaging.amqp.AmqpConnectorIncomingConfiguration;
import io.smallrye.reactive.messaging.amqp.AmqpMessage;
import io.vertx.mutiny.core.Context;

/**
 * Handles nacked incoming AMQP messages.
 * <p>
 * To provide a custom failure strategy, expose an {@code @ApplicationScoped} bean implementing {@link Factory},
 * qualified with {@code @Identifier("my-strategy")}, and set {@code failure-strategy=my-strategy} on the channel.
 */
@Experimental("Experimental API")
public interface AmqpFailureHandler {

    /**
     * Identifiers of the built-in failure strategies.
     * See <a href="http://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#section-delivery-state">AMQP
     * delivery states</a>.
     */
    interface Strategy {
        /** Mark the message as {@code rejected} and fail-stop the channel. */
        String FAIL = "fail";
        /** Mark the message as {@code accepted} and continue. */
        String ACCEPT = "accept";
        /** Mark the message as {@code released} and continue. The broker can redeliver it. */
        String RELEASE = "release";
        /** Mark the message as {@code rejected} and continue. */
        String REJECT = "reject";
        /**
         * Mark the message as {@code modified} with {@code delivery-failed} and continue.
         * The delivery count is incremented, the message may be redelivered on the same node.
         */
        String MODIFIED_FAILED = "modified-failed";
        /**
         * Mark the message as {@code modified} with {@code delivery-failed} and {@code undeliverable-here} and continue.
         * The message is not redelivered on this node, but may be redelivered on another node.
         */
        String MODIFIED_FAILED_UNDELIVERABLE_HERE = "modified-failed-undeliverable-here";
    }

    /**
     * Creates the failure handler of a channel. Implementations are CDI beans qualified with {@code @Identifier}.
     */
    interface Factory {
        AmqpFailureHandler create(AmqpConnectorIncomingConfiguration config,
                BiConsumer<String, Throwable> reportFailure);
    }

    /**
     * Handles a nacked message: settle the AMQP delivery and, optionally, report the failure.
     *
     * @param message the incoming message
     * @param context the context on which the delivery must be settled
     * @param reason the nack reason
     * @param metadata the nack metadata, may contain an {@link io.smallrye.reactive.messaging.amqp.AmqpAcknowledgement}
     * @return a completion stage completed when the message is settled
     */
    <V> CompletionStage<Void> handle(AmqpMessage<V> message, Context context, Throwable reason, Metadata metadata);

}
