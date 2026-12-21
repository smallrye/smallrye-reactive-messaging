package io.smallrye.reactive.messaging.rabbitmq.ack;

import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.concurrent.TimeUnit;

import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Envelope;

import io.smallrye.reactive.messaging.rabbitmq.IncomingRabbitMQMessage;
import io.smallrye.reactive.messaging.rabbitmq.RabbitMQRejectMetadata;
import io.vertx.core.Vertx;

/**
 * Checks how {@link RabbitMQNack} settles a single message.
 * <p>
 * Since RabbitMQ 4.3, quorum queues only count a message requeued with {@code basic.reject} as a failed delivery, so
 * a message requeued with {@code basic.nack} never reaches the queue's {@code x-delivery-limit}.
 */
public class RabbitMQNackTest {

    private static final long DELIVERY_TAG = 42L;

    private Vertx vertx;
    private Channel channel;
    private RabbitMQNack nack;

    @BeforeEach
    public void setUp() {
        vertx = Vertx.vertx();
        channel = mock(Channel.class);
        nack = new RabbitMQNack(channel, vertx.getOrCreateContext(), false);
    }

    @AfterEach
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testRequeueRejectsTheMessage() throws Exception {
        nack.handle(message(), Metadata.of(new RabbitMQRejectMetadata(true)), new Exception("boom"))
                .toCompletableFuture().get(10, TimeUnit.SECONDS);

        verify(channel).basicReject(DELIVERY_TAG, true);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    public void testDefaultRejectsWithoutRequeue() throws Exception {
        nack.handle(message(), Metadata.empty(), new Exception("boom"))
                .toCompletableFuture().get(10, TimeUnit.SECONDS);

        verify(channel).basicReject(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    private IncomingRabbitMQMessage<byte[]> message() {
        return new IncomingRabbitMQMessage<>(new Envelope(DELIVERY_TAG, false, "exchange", "key"),
                new AMQP.BasicProperties.Builder().build(), new byte[0],
                IncomingRabbitMQMessage.BYTE_ARRAY_CONVERTER,
                RabbitMQAutoAck.INSTANCE, RabbitMQAutoAck.INSTANCE, null, null);
    }
}
