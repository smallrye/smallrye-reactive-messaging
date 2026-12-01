package io.smallrye.reactive.messaging.jms;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.jms.*;

import org.apache.activemq.artemis.jms.client.ActiveMQJMSConnectionFactory;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.helpers.Subscriptions;
import io.smallrye.reactive.messaging.json.JsonMapping;
import io.smallrye.reactive.messaging.support.JmsTestBase;
import io.smallrye.reactive.messaging.test.common.config.MapBasedConfig;

@SuppressWarnings("ConstantConditions")
public class JmsSinkTest extends JmsTestBase {

    private JMSContext jms;
    private ActiveMQJMSConnectionFactory factory;
    private JsonMapping jsonMapping;
    private ExecutorService executor;
    private Flow.Subscriber<org.eclipse.microprofile.reactive.messaging.Message<?>> subscriber;

    @BeforeEach
    public void init() {
        factory = new ActiveMQJMSConnectionFactory(
                "tcp://localhost:61616",
                null, null);
        jms = factory.createContext();
        jsonMapping = new TestMapping();
        executor = Executors.newFixedThreadPool(3);
    }

    @AfterEach
    public void close() {
        jms.close();
        factory.close();
        executor.shutdown();
    }

    private JmsResourceHolder<JMSProducer> getResourceHolder() {
        return new JmsResourceHolder<>("jms", () -> jms);
    }

    @Test
    public void testDefaultConfiguration() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        subscriber.onNext(Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true))));

        await().until(() -> client.messages.size() >= 1);
        await().untilTrue(acked);
        assertThat(client.messages.get(0).getBody(String.class)).isEqualTo("hello");
    }

    @Test
    public void testDefaultConfigurationAgainstTopic() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "my-topic")
                .with("destination-type", "topic")
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client1 = new MyJmsClient(jms.createTopic("my-topic"));
        MyJmsClient client2 = new MyJmsClient(jms.createTopic("my-topic"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        subscriber.onNext(Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true))));

        await().until(() -> client1.messages.size() >= 1);
        await().until(() -> client2.messages.size() >= 1);
        await().untilTrue(acked);
        assertThat(client1.messages.get(0).getBody(String.class)).isEqualTo("hello");
        assertThat(client2.messages.get(0).getBody(String.class)).isEqualTo("hello");
    }

    @Test
    public void testWithDeliveryDelayAndMode() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("delivery-delay", 1500L)
                .with("delivery-mode", "non_persistent")
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        subscriber.onNext(Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true))));

        await()
                .atLeast(1, TimeUnit.SECONDS)
                .until(() -> client.messages.size() >= 1);
        await().untilTrue(acked);
        assertThat(client.messages.get(0).getBody(String.class)).isEqualTo("hello");
        assertThat(client.messages.get(0).getJMSMessageID()).isNotNull();
        assertThat(client.messages.get(0).getJMSTimestamp()).isPositive();
    }

    @Test
    public void testDisablingMessageIdAndTimestamp() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("disable-message-id", true)
                .with("disable-message-timestamp", true)
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        subscriber.onNext(Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true))));

        await()
                .until(() -> client.messages.size() >= 1);
        await().untilTrue(acked);
        assertThat(client.messages.get(0).getBody(String.class)).isEqualTo("hello");
        assertThat(client.messages.get(0).getJMSMessageID()).isNull();
        assertThat(client.messages.get(0).getJMSTimestamp()).isEqualTo(0L);
    }

    @Test
    public void testWithCorrelationIdAndPriorityAndTTL() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("correlation-id", "my-correlation")
                .with("priority", 5)
                .with("ttl", 1000L)
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        subscriber.onNext(Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true))));

        await()
                .until(() -> client.messages.size() >= 1);
        await().untilTrue(acked);
        assertThat(client.messages.get(0).getBody(String.class)).isEqualTo("hello");
        assertThat(client.messages.get(0).getJMSPriority()).isEqualTo(5);
        assertThat(client.messages.get(0).getJMSCorrelationID()).isEqualTo("my-correlation");
    }

    @Test
    public void testWithReplyTo() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("reply-to", "my-response")
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        subscriber.onNext(Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true))));

        await()
                .until(() -> client.messages.size() >= 1);
        await().untilTrue(acked);
        assertThat(client.messages.get(0).getBody(String.class)).isEqualTo("hello");
        assertThat(client.messages.get(0).getJMSReplyTo())
                .isInstanceOf(Queue.class);
    }

    @SuppressWarnings("ConstantConditions")
    @Test
    public void testWithReplyToTopic() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("reply-to", "my-response")
                .with("reply-to-destination-type", "topic")
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        subscriber.onNext(Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true))));

        await()
                .until(() -> client.messages.size() >= 1);
        await().untilTrue(acked);
        assertThat(client.messages.get(0).getBody(String.class)).isEqualTo("hello");
        assertThat(client.messages.get(0).getJMSReplyTo())
                .isInstanceOf(Topic.class);
    }

    @Test
    public void testWithReplyToWithInvalidDestinationType() {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("reply-to", "my-response")
                .with("reply-to-destination-type", "invalid")
                .with("channel-name", "jms");
        assertThatThrownBy(() -> new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping, executor))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @SuppressWarnings("ConstantConditions")
    @Test
    public void testPropagation() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("channel-name", "jms")
                .with("ttl", 10000L);
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());
        AtomicBoolean acked = new AtomicBoolean();
        Message<String> hello = Message.of("hello",
                () -> CompletableFuture.runAsync(() -> acked.set(true)));

        Destination rt = jms.createQueue("reply-to");

        OutgoingJmsMessageMetadata metadata = OutgoingJmsMessageMetadata.builder()
                .withCorrelationId("my-correlation-id")
                .withReplyTo(rt)
                .withDeliveryMode(DeliveryMode.PERSISTENT)
                .withType(String.class.getName())
                .build();

        hello = hello.withMetadata(Collections.singleton(metadata));
        subscriber.onNext(hello);

        await().until(() -> client.messages.size() >= 1);
        await().untilTrue(acked);
        jakarta.jms.Message message = client.messages.get(0);
        assertThat(message.getBody(String.class)).isEqualTo("hello");
        assertThat(message.getJMSCorrelationID()).isEqualTo("my-correlation-id");
        assertThat(message.getJMSReplyTo()).isEqualTo(rt);
        assertThat(message.getJMSDeliveryMode()).isEqualTo(2);
        assertThat(message.getJMSType()).isEqualTo(String.class.getName());

    }

    @Test
    public void testPerMessageProducerSettingsDoNotLeak() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("channel-name", "jms");
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());

        OutgoingJmsMessageMetadata metadata = OutgoingJmsMessageMetadata.builder()
                .withPriority(7)
                .withTimeToLive(60_000)
                .withDeliveryDelay(500)
                .withDeliveryMode(DeliveryMode.NON_PERSISTENT)
                .build();
        long sentAt = System.currentTimeMillis();
        sendAndAwait(client, 1, Message.of("first").addMetadata(metadata));
        sendAndAwait(client, 2, Message.of("second"));
        sendAndAwait(client, 3, Message.of("third").addMetadata(OutgoingJmsMessageMetadata.builder().build()));

        jakarta.jms.Message first = client.messages.stream()
                .filter(m -> "first".equals(body(m))).findFirst().orElseThrow();
        assertThat(first.getJMSPriority()).isEqualTo(7);
        assertThat(first.getJMSExpiration()).isGreaterThan(0);
        assertThat(first.getJMSDeliveryTime()).isGreaterThanOrEqualTo(sentAt + 500);
        assertThat(first.getJMSDeliveryMode()).isEqualTo(DeliveryMode.NON_PERSISTENT);
        for (jakarta.jms.Message m : client.messages) {
            if (m != first) {
                assertThat(m.getJMSPriority()).isEqualTo(jakarta.jms.Message.DEFAULT_PRIORITY);
                assertThat(m.getJMSExpiration()).isZero();
                assertThat(m.getJMSDeliveryMode()).isEqualTo(DeliveryMode.PERSISTENT);
            }
        }
    }

    @Test
    public void testPerMessageSettingsFallBackToChannelConfiguration() throws JMSException {
        MapBasedConfig config = new MapBasedConfig()
                .with("destination", "queue-one")
                .with("channel-name", "jms")
                .with("priority", 2);
        JmsSink sink = new JmsSink(getResourceHolder(), new JmsConnectorOutgoingConfiguration(config),
                UnsatisfiedInstance.instance(),
                jsonMapping,
                executor);
        MyJmsClient client = new MyJmsClient(jms.createQueue("queue-one"));
        subscriber = sink.getSink();
        subscriber.onSubscribe(new Subscriptions.EmptySubscription());

        sendAndAwait(client, 1, Message.of("first").addMetadata(OutgoingJmsMessageMetadata.builder().withPriority(9).build()));
        sendAndAwait(client, 2, Message.of("second"));

        assertThat(client.messages.get(0).getJMSPriority()).isEqualTo(9);
        assertThat(client.messages.get(1).getJMSPriority()).isEqualTo(2);
    }

    @Test
    public void testInvalidPerMessageSettingsAreRejected() {
        assertThatThrownBy(() -> OutgoingJmsMessageMetadata.builder().withPriority(10).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OutgoingJmsMessageMetadata.builder().withDeliveryDelay(-2).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OutgoingJmsMessageMetadata.builder().withTimeToLive(-2).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OutgoingJmsMessageMetadata.builder().withDeliveryMode(0).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    private void sendAndAwait(MyJmsClient client, int expected, Message<?> message) {
        subscriber.onNext(message);
        await().until(() -> client.messages.size() >= expected);
    }

    private static String body(jakarta.jms.Message m) {
        try {
            return m.getBody(String.class);
        } catch (JMSException e) {
            throw new RuntimeException(e);
        }
    }

    private class MyJmsClient {

        private final List<jakarta.jms.Message> messages = new CopyOnWriteArrayList<>();

        MyJmsClient(Destination destination) {
            JMSConsumer consumer = jms.createConsumer(destination);
            consumer.setMessageListener(messages::add);
        }
    }

}
