package io.smallrye.reactive.messaging.rabbitmq.ack;

import static io.smallrye.reactive.messaging.rabbitmq.i18n.RabbitMQLogging.log;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

import org.eclipse.microprofile.reactive.messaging.Metadata;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ShutdownSignalException;

import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.rabbitmq.IncomingRabbitMQMessage;
import io.smallrye.reactive.messaging.rabbitmq.IncomingRabbitMQMetadata;
import io.smallrye.reactive.messaging.rabbitmq.RabbitMQRejectMetadata;
import io.vertx.core.Context;

/**
 * Negative acknowledgement handler for RabbitMQ messages.
 * Calls channel.basicReject() to reject the message with optional requeue.
 * <p>
 * {@code basic.reject} is used rather than {@code basic.nack} because, since RabbitMQ 4.3, quorum queues only count a
 * rejected and requeued message as a failed delivery: a message requeued with {@code basic.nack} never reaches the
 * queue's {@code x-delivery-limit}. For a single delivery tag, both methods are otherwise equivalent.
 */
public class RabbitMQNack implements RabbitMQNackHandler {

    private final Channel channel;
    private final Context context;
    private final boolean defaultRequeue;

    public RabbitMQNack(Channel channel, Context context, boolean defaultRequeue) {
        this.channel = channel;
        this.context = context;
        this.defaultRequeue = defaultRequeue;
    }

    @Override
    public <V> CompletionStage<Void> handle(IncomingRabbitMQMessage<V> message, Metadata metadata, Throwable failure) {
        IncomingRabbitMQMetadata rabbitMetadata = message.getRabbitMQMetadata();

        // Get requeue flag from metadata or use default
        boolean requeue = Optional.ofNullable(metadata)
                .flatMap(md -> md.get(RabbitMQRejectMetadata.class))
                .map(RabbitMQRejectMetadata::isRequeue)
                .orElse(defaultRequeue);

        return Uni.createFrom().item(() -> {
            try {
                channel.basicReject(rabbitMetadata.getDeliveryTag(), requeue);
                return null;
            } catch (ShutdownSignalException e) {
                log.ackFailedChannelClosed(e);
                return null;
            } catch (IOException e) {
                throw new RuntimeException("Failed to nack message", e);
            }
        })
                .runSubscriptionOn(command -> context.runOnContext(x -> command.run()))
                .subscribeAsCompletionStage()
                .thenApply(x -> null);
    }

    /**
     * Nack with custom multiple and requeue flags.
     */
    public CompletionStage<Void> nack(long deliveryTag, boolean multiple, boolean requeue) {
        return Uni.createFrom().item(() -> {
            try {
                channel.basicNack(deliveryTag, multiple, requeue);
                return null;
            } catch (ShutdownSignalException e) {
                log.ackFailedChannelClosed(e);
                return null;
            } catch (IOException e) {
                throw new RuntimeException("Failed to nack message", e);
            }
        })
                .runSubscriptionOn(command -> context.runOnContext(x -> command.run()))
                .subscribeAsCompletionStage()
                .thenApply(x -> null);
    }
}
