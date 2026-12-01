package io.smallrye.reactive.messaging.amqp;

import java.util.function.Consumer;

import io.smallrye.common.annotation.Experimental;
import io.vertx.mutiny.amqp.AmqpMessage;

/**
 * Mutable metadata attached to every incoming AMQP message.
 * Processing code uses it to choose the AMQP disposition applied when the message is acked or nacked.
 * <p>
 * Retrieve the existing instance and modify it in place:
 *
 * <pre>
 * msg.getMetadata(AmqpAcknowledgement.class).ifPresent(a -&gt; a.rejected().fatal(false));
 * return msg.nack(failure);
 * </pre>
 *
 * Alternatively, pass a new instance in the metadata of the {@code ack} / {@code nack} call
 * (or attach it to the message you ack/nack): it takes precedence over the one attached to the incoming message.
 * <p>
 * Resolution rules:
 * <ul>
 * <li>On <strong>ack</strong>: the disposition defaults to {@code accepted}. Setting another disposition
 * (e.g. {@link #released()}) changes the outcome of a successful processing. {@link #fatal(boolean)} is ignored.</li>
 * <li>On <strong>nack</strong>: the disposition and the fatal flag are resolved independently. Each one that is not set
 * falls back to the channel {@code failure-strategy} (for example, {@code fail} is {@code rejected} + fatal,
 * {@code reject} is {@code rejected} + non-fatal). A fatal nack stops the channel (fail-stop).</li>
 * </ul>
 */
@Experimental("Experimental API")
public class AmqpAcknowledgement {

    private volatile Consumer<AmqpMessage> disposition;
    private volatile Boolean fatal;

    /**
     * Mark the AMQP message as {@code accepted}.
     */
    public AmqpAcknowledgement accepted() {
        this.disposition = AmqpMessage::accepted;
        return this;
    }

    /**
     * Mark the AMQP message as {@code rejected}.
     */
    public AmqpAcknowledgement rejected() {
        this.disposition = AmqpMessage::rejected;
        return this;
    }

    /**
     * Mark the AMQP message as {@code released}. The broker can redeliver it.
     */
    public AmqpAcknowledgement released() {
        this.disposition = AmqpMessage::released;
        return this;
    }

    /**
     * Mark the AMQP message as {@code modified} with {@code delivery-failed}. The delivery count is incremented and the
     * message may be redelivered on the same node.
     *
     * @see <a href="http://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-modified">modified</a>
     */
    public AmqpAcknowledgement modifiedFailed() {
        this.disposition = m -> m.modified(true, false);
        return this;
    }

    /**
     * Mark the AMQP message as {@code modified} with {@code delivery-failed} and {@code undeliverable-here}. The message
     * is not redelivered on this node, but may be redelivered on another node.
     *
     * @see <a href="http://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html#type-modified">modified</a>
     */
    public AmqpAcknowledgement modifiedFailedUndeliverableHere() {
        this.disposition = m -> m.modified(true, true);
        return this;
    }

    /**
     * Make the nack fatal (fail-stop the channel). Shortcut for {@code fatal(true)}. Ignored on ack.
     */
    public AmqpAcknowledgement fatal() {
        return fatal(true);
    }

    /**
     * Override whether the nack stops the channel, whatever the channel {@code failure-strategy}. Ignored on ack.
     */
    public AmqpAcknowledgement fatal(boolean fatal) {
        this.fatal = fatal;
        return this;
    }

    /**
     * @return the disposition, {@code null} if not set
     */
    public Consumer<AmqpMessage> getDisposition() {
        return disposition;
    }

    /**
     * @return the fatal flag, {@code null} if not set (the channel failure strategy decides)
     */
    public Boolean getFatal() {
        return fatal;
    }
}
