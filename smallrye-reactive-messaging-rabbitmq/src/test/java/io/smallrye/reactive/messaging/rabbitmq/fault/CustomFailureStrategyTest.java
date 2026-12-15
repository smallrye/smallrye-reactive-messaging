package io.smallrye.reactive.messaging.rabbitmq.fault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.enterprise.context.ApplicationScoped;

import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Metadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import io.smallrye.common.annotation.Identifier;
import io.smallrye.reactive.messaging.rabbitmq.IncomingRabbitMQMessage;
import io.smallrye.reactive.messaging.rabbitmq.IncomingRabbitMQMetadata;
import io.smallrye.reactive.messaging.rabbitmq.RabbitMQConnector;
import io.smallrye.reactive.messaging.rabbitmq.RabbitMQConnectorIncomingConfiguration;
import io.smallrye.reactive.messaging.rabbitmq.RabbitMQRejectMetadata;
import io.smallrye.reactive.messaging.rabbitmq.WeldTestBase;
import io.smallrye.reactive.messaging.test.common.config.MapBasedConfig;
import io.vertx.mutiny.core.Context;

/**
 * A failure strategy named after a {@link RabbitMQFailureHandler.Factory} bean, whose handler settles the messages.
 */
public class CustomFailureStrategyTest extends WeldTestBase {

    // what the failure handler saw: payload, redeliver flag and the "origin" header
    static final List<String> handled = new CopyOnWriteArrayList<>();

    @Override
    @BeforeEach
    public void initWeld() {
        super.initWeld();
        handled.clear();
        addBeans(RequeueOnceFactory.class, AckFactory.class);
    }

    private MapBasedConfig config(String failureStrategy) {
        return commonConfig()
                .with("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .with("mp.messaging.incoming.data.queue.name", queueName)
                .with("mp.messaging.incoming.data.exchange.name", exchangeName)
                .with("mp.messaging.incoming.data.exchange.routing-keys", routingKeys)
                .with("mp.messaging.incoming.data.tracing.enabled", false)
                .with("mp.messaging.incoming.data.failure-strategy", failureStrategy);
    }

    private void produceMessages() {
        AtomicInteger counter = new AtomicInteger(1);
        usage.produce(exchangeName, queueName, routingKeys, 3, counter::getAndIncrement,
                new AMQP.BasicProperties.Builder()
                        .contentType("text/plain")
                        .headers(Map.of("origin", "test"))
                        .build());
    }

    /**
     * Stops the application, which returns the messages it didn't settle to the queue, and counts them.
     */
    private int messagesLeftInQueue() throws Exception {
        container.shutdown();
        container = null;
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername(System.getProperty("rabbitmq-username"));
        factory.setPassword(System.getProperty("rabbitmq-password"));
        try (Connection connection = factory.newConnection(); Channel channel = connection.createChannel()) {
            return (int) channel.messageCount(queueName);
        }
    }

    @Test
    void handlerRequeuesAndThenRejects() throws Exception {
        runApplication(config("requeue-once"), NackingBean.class);
        produceMessages();

        await().until(() -> handled.size() == 6);
        assertThat(handled).containsExactlyInAnyOrder(
                "1 false test", "2 false test", "3 false test",
                "1 true test", "2 true test", "3 true test");
        assertThat(messagesLeftInQueue()).isZero();
    }

    @Test
    void handlerAcks() throws Exception {
        runApplication(config("ack"), NackingBean.class);
        produceMessages();

        await().until(() -> handled.size() == 3);
        await().pollDelay(Duration.ofSeconds(1)).until(() -> handled.size() == 3);
        assertThat(handled).containsExactlyInAnyOrder("1 false test", "2 false test", "3 false test");
        assertThat(messagesLeftInQueue()).isZero();
    }

    private static <V> void record(IncomingRabbitMQMessage<V> message) {
        IncomingRabbitMQMetadata metadata = message.getMetadata(IncomingRabbitMQMetadata.class).orElseThrow();
        handled.add(new String((byte[]) message.getPayload(), StandardCharsets.UTF_8)
                + " " + metadata.isRedeliver()
                + " " + metadata.getHeaders().get("origin"));
    }

    /**
     * Requeues a message the first time it fails, and rejects it without requeue the second time.
     */
    @ApplicationScoped
    @Identifier("requeue-once")
    public static class RequeueOnceFactory implements RabbitMQFailureHandler.Factory {
        @Override
        public RabbitMQFailureHandler create(RabbitMQConnectorIncomingConfiguration config, RabbitMQConnector connector) {
            return new RabbitMQFailureHandler() {
                @Override
                public <V> CompletionStage<Void> handle(IncomingRabbitMQMessage<V> message, Metadata metadata,
                        Context context, Throwable reason) {
                    record(message);
                    boolean requeue = !message.getRabbitMQMetadata().isRedeliver();
                    return message.nack(reason, Metadata.of(new RabbitMQRejectMetadata(requeue)));
                }
            };
        }
    }

    /**
     * Acknowledges the failed messages.
     */
    @ApplicationScoped
    @Identifier("ack")
    public static class AckFactory implements RabbitMQFailureHandler.Factory {
        @Override
        public RabbitMQFailureHandler create(RabbitMQConnectorIncomingConfiguration config, RabbitMQConnector connector) {
            return new RabbitMQFailureHandler() {
                @Override
                public <V> CompletionStage<Void> handle(IncomingRabbitMQMessage<V> message, Metadata metadata,
                        Context context, Throwable reason) {
                    record(message);
                    return message.ack();
                }
            };
        }
    }

    @ApplicationScoped
    public static class NackingBean {
        @Incoming("data")
        public CompletionStage<Void> process(Message<String> message) {
            return message.nack(new RuntimeException("failed"));
        }
    }
}
