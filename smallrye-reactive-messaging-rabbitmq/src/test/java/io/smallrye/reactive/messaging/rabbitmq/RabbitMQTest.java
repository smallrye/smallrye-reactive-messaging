package io.smallrye.reactive.messaging.rabbitmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import jakarta.enterprise.context.ApplicationScoped;

import org.eclipse.microprofile.reactive.messaging.Message;
import org.junit.jupiter.api.Test;

import io.netty.handler.codec.http.HttpHeaderValues;
import io.smallrye.reactive.messaging.OutgoingInterceptor;
import io.smallrye.reactive.messaging.OutgoingMessageMetadata;
import io.smallrye.reactive.messaging.rabbitmq.fault.RabbitMQFailureHandler;
import io.smallrye.reactive.messaging.test.common.config.MapBasedConfig;
import io.smallrye.reactive.messaging.test.common.config.SmallRyeConfigTestUtil;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

@SuppressWarnings("ConstantConditions")
class RabbitMQTest extends WeldTestBase {

    @Test
    void testOutgoingDeclarations() throws Exception {
        final boolean exchangeDurable = false;
        final boolean exchangeAutoDelete = true;
        final String exchangeType = "fanout";

        weld.addBeanClass(OutgoingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.durable", exchangeDurable)
                .put("mp.messaging.outgoing.sink.exchange.auto-delete", exchangeAutoDelete)
                .put("mp.messaging.outgoing.sink.exchange.type", exchangeType)
                .put("mp.messaging.outgoing.sink.exchange.declare", true)
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        final JsonObject exchange = usage.getExchange(exchangeName);
        assertThat(exchange).isNotNull();
        assertThat(exchange.getString("name")).isEqualTo(exchangeName);
        assertThat(exchange.getString("type")).isEqualTo(exchangeType);
        assertThat(exchange.getBoolean("auto_delete")).isEqualTo(exchangeAutoDelete);
        assertThat(exchange.getBoolean("durable")).isEqualTo(exchangeDurable);
        assertThat(exchange.getBoolean("internal")).isFalse();
    }

    @Test
    void testIncomingDeclarations() throws Exception {
        final boolean exchangeDurable = false;
        final boolean exchangeAutoDelete = true;
        final String exchangeType = "fanout";

        final boolean queueDurable = false;
        final boolean queueExclusive = true;
        final boolean queueAutoDelete = true;
        final long queueTtl = 10000L;
        final String queueType = "classic";
        final String queueMode = "default";

        final String routingKeys = "urgent, normal";
        final String arguments = "key1:value1,key2:value2";

        weld.addBeanClass(IncomingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.durable", exchangeDurable)
                .put("mp.messaging.incoming.data.exchange.auto-delete", exchangeAutoDelete)
                .put("mp.messaging.incoming.data.exchange.type", exchangeType)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.durable", queueDurable)
                .put("mp.messaging.incoming.data.queue.exclusive", queueExclusive)
                .put("mp.messaging.incoming.data.queue.auto-delete", queueAutoDelete)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.queue.ttl", queueTtl)
                .put("mp.messaging.incoming.data.queue.x-queue-type", queueType)
                .put("mp.messaging.incoming.data.queue.x-queue-mode", queueMode)
                .put("mp.messaging.incoming.data.queue.single-active-consumer", true)
                .put("mp.messaging.incoming.data.routing-keys", routingKeys)
                .put("mp.messaging.incoming.data.arguments", arguments)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        final JsonObject exchange = usage.getExchange(exchangeName);
        assertThat(exchange).isNotNull();
        assertThat(exchange.getString("name")).isEqualTo(exchangeName);
        assertThat(exchange.getString("type")).isEqualTo(exchangeType);
        assertThat(exchange.getBoolean("auto_delete")).isEqualTo(exchangeAutoDelete);
        assertThat(exchange.getBoolean("durable")).isEqualTo(exchangeDurable);
        assertThat(exchange.getBoolean("internal")).isFalse();

        final JsonObject queue = usage.getQueue(queueName);
        assertThat(queue).isNotNull();
        assertThat(queue.getString("name")).isEqualTo(queueName);
        assertThat(queue.getBoolean("auto_delete")).isEqualTo(queueAutoDelete);
        assertThat(queue.getBoolean("durable")).isEqualTo(queueDurable);
        assertThat(queue.getBoolean("exclusive")).isEqualTo(queueExclusive);
        assertThat(queue.getString("type")).isEqualTo(queueType);

        final JsonObject queueArguments = queue.getJsonObject("arguments");
        assertThat(queueArguments).isNotNull();
        assertThat(queueArguments.getString("x-dead-letter-exchange")).isNull();
        assertThat(queueArguments.getString("x-dead-letter-routing-key")).isNull();
        assertThat(queueArguments.getLong("x-message-ttl")).isEqualTo(queueTtl);
        assertThat(queueArguments.getString("x-queue-type")).isEqualTo(queueType);
        assertThat(queueArguments.getString("x-queue-mode")).isEqualTo(queueMode);
        assertThat(queueArguments.getBoolean("x-single-active-consumer")).isEqualTo(true);

        final JsonArray queueBindings = usage.getBindings(exchangeName, queueName);
        assertThat(queueBindings.size()).isEqualTo(2);

        final List<?> bindings = queueBindings.stream()
                .sorted(Comparator.comparing(x -> ((JsonObject) x).getString("routing_key")))
                .collect(Collectors.toList());

        final JsonObject binding1 = (JsonObject) bindings.get(0);
        assertThat(binding1).isNotNull();
        assertThat(binding1.getString("source")).isEqualTo(exchangeName);
        assertThat(binding1.getString("vhost")).isEqualTo("/");
        assertThat(binding1.getString("destination")).isEqualTo(queueName);
        assertThat(binding1.getString("destination_type")).isEqualTo("queue");
        assertThat(binding1.getString("routing_key")).isEqualTo("normal");

        final JsonObject binding1Arguments = binding1.getJsonObject("arguments");
        assertThat(binding1Arguments.getString("key1")).isEqualTo("value1");
        assertThat(binding1Arguments.getString("key2")).isEqualTo("value2");

        final JsonObject binding2 = (JsonObject) bindings.get(1);
        assertThat(binding2).isNotNull();
        assertThat(binding2.getString("source")).isEqualTo(exchangeName);
        assertThat(binding2.getString("vhost")).isEqualTo("/");
        assertThat(binding2.getString("destination")).isEqualTo(queueName);
        assertThat(binding2.getString("destination_type")).isEqualTo("queue");
        assertThat(binding2.getString("routing_key")).isEqualTo("urgent");
    }

    @Test
    void testSharedConnectionIncomingAndOutgoingStartup() {
        final String routingKey = "shared";

        weld.addBeanClass(IncomingBean.class);
        weld.addBeanClass(OutgoingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.shared-connection-name", "shared-connection")
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", true)
                .put("mp.messaging.outgoing.sink.shared-connection-name", "shared-connection")
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
    }

    @Test
    void testSharedConnectionIncomingUsesEventLoopContext() throws Exception {
        final String routingKey = "shared";

        weld.addBeanClass(IncomingContextBean.class);
        weld.addBeanClass(OutgoingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.shared-connection-name", "shared-connection")
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", true)
                .put("mp.messaging.outgoing.sink.default-routing-key", routingKey)
                .put("mp.messaging.outgoing.sink.shared-connection-name", "shared-connection")
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        IncomingContextBean bean = get(container, IncomingContextBean.class);
        await().untilAsserted(() -> {
            JsonArray connections = usage.getConnections();
            assertThat(connections).isNotNull();

            List<String> sharedConnectionNames = connections.stream()
                    .map(JsonObject.class::cast)
                    .map(RabbitMQTest::getConnectionName)
                    .filter(name -> name != null && name.startsWith("shared-connection"))
                    .distinct()
                    .collect(Collectors.toList());
            assertThat(sharedConnectionNames).hasSize(1);
        });

        usage.produce(exchangeName, queueName, routingKey, 1, () -> 1);

        assertThat(bean.awaitMessage(10, TimeUnit.SECONDS)).isTrue();
        assertThat(bean.getMessageContext()).isNotNull();
        assertThat(bean.isEventLoopContext()).isTrue();
    }

    @Test
    void testSharedConnectionNameIsNotSuffixed() throws Exception {
        final String routingKey = "shared";

        weld.addBeanClass(IncomingBean.class);
        weld.addBeanClass(OutgoingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.shared-connection-name", "shared-connection")
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", true)
                .put("mp.messaging.outgoing.sink.shared-connection-name", "shared-connection")
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        await().untilAsserted(() -> {
            JsonArray connections = usage.getConnections();
            assertThat(connections).isNotNull();

            List<String> sharedConnectionNames = connections.stream()
                    .map(JsonObject.class::cast)
                    .map(RabbitMQTest::getConnectionName)
                    .filter(name -> "shared-connection".equals(name))
                    .distinct()
                    .collect(Collectors.toList());
            assertThat(sharedConnectionNames).hasSize(1);
        });
    }

    @Test
    void testDefaultConnectionNameIncludesDirection() throws Exception {
        final String routingKey = "default";

        weld.addBeanClass(IncomingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        await().untilAsserted(() -> {
            JsonArray connections = usage.getConnections();
            assertThat(connections).isNotNull();

            boolean hasDefaultName = connections.stream()
                    .map(JsonObject.class::cast)
                    .map(RabbitMQTest::getConnectionName)
                    .anyMatch(name -> "data (Incoming)".equals(name));
            assertThat(hasDefaultName).isTrue();
        });
    }

    private static String getConnectionName(JsonObject connection) {
        String connectionName = connection.getString("connection_name");
        if (connectionName != null) {
            return connectionName;
        }

        JsonObject properties = connection.getJsonObject("client_properties");
        if (properties == null) {
            return null;
        }

        return properties.getString("connection_name");
    }

    @Test
    void testSharedConnectionConfigMismatchFailsStartup() {
        final String routingKey = "shared";

        weld.addBeanClass(IncomingBean.class);
        weld.addBeanClass(OutgoingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.shared-connection-name", "shared")
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", true)
                .put("mp.messaging.outgoing.sink.shared-connection-name", "shared")
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", "some-other-host")
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        assertThatThrownBy(() -> {
            SmallRyeConfigTestUtil.installConfig();
            container = weld.initialize();
        })
                .isInstanceOf(Exception.class)
                .hasStackTraceContaining("mismatched configuration");
    }

    /**
     * Verifies that Exchanges, Queues and Bindings are correctly declared as a result of
     * incoming connector configuration that specifies DLQ/DLX overrides.
     */
    @Test
    void testIncomingDeclarationsWithDLQ() throws Exception {
        final boolean exchangeDurable = false;
        final boolean exchangeAutoDelete = true;
        final String exchangeType = "fanout";

        final boolean queueDurable = false;
        final boolean queueExclusive = true;
        final boolean queueAutoDelete = true;
        final long queueTtl = 10000L;

        final String dlqName = "dlqIncomingDeclareTest";
        final String dlxName = "dlxIncomingDeclareTest";
        final String dlxType = "topic";
        final String dlxRoutingKey = "failure";
        final String dlqQueueType = "classic";
        final String dlqQueueMode = "default";
        final long dlqTtl = 10000L;
        final String dlqDlx = "dlqIncomingDlx";
        final String dlqDlxRoutingKey = "failure";

        final String routingKeys = "urgent, normal";

        weld.addBeanClass(IncomingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.durable", exchangeDurable)
                .put("mp.messaging.incoming.data.exchange.auto-delete", exchangeAutoDelete)
                .put("mp.messaging.incoming.data.exchange.type", exchangeType)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.durable", queueDurable)
                .put("mp.messaging.incoming.data.queue.exclusive", queueExclusive)
                .put("mp.messaging.incoming.data.queue.auto-delete", queueAutoDelete)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.queue.ttl", queueTtl)
                .put("mp.messaging.incoming.data.routing-keys", routingKeys)
                .put("mp.messaging.incoming.data.auto-bind-dlq", true)
                .put("mp.messaging.incoming.data.dead-letter-queue-name", dlqName)
                .put("mp.messaging.incoming.data.dead-letter-exchange", dlxName)
                .put("mp.messaging.incoming.data.dead-letter-exchange-type", dlxType)
                .put("mp.messaging.incoming.data.dead-letter-routing-key", dlxRoutingKey)
                .put("mp.messaging.incoming.data.dead-letter-ttl", dlqTtl)
                .put("mp.messaging.incoming.data.dead-letter-dlx", dlqDlx)
                .put("mp.messaging.incoming.data.dead-letter-dlx-routing-key", dlqDlxRoutingKey)
                .put("mp.messaging.incoming.data.dlx.declare", true)
                .put("mp.messaging.incoming.data.dead-letter-queue-type", dlqQueueType)
                .put("mp.messaging.incoming.data.dead-letter-queue-mode", dlqQueueMode)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        // verify exchange
        final JsonObject exchange = usage.getExchange(exchangeName);
        assertThat(exchange).isNotNull();
        assertThat(exchange.getString("name")).isEqualTo(exchangeName);
        assertThat(exchange.getString("type")).isEqualTo(exchangeType);
        assertThat(exchange.getBoolean("auto_delete")).isEqualTo(exchangeAutoDelete);
        assertThat(exchange.getBoolean("durable")).isEqualTo(exchangeDurable);
        assertThat(exchange.getBoolean("internal")).isFalse();

        // verify dlx
        final JsonObject dlx = usage.getExchange(dlxName);
        assertThat(dlx).isNotNull();
        assertThat(dlx.getString("name")).isEqualTo(dlxName);
        assertThat(dlx.getString("type")).isEqualTo(dlxType);
        assertThat(dlx.getBoolean("auto_delete")).isFalse();
        assertThat(dlx.getBoolean("durable")).isTrue();
        assertThat(dlx.getBoolean("internal")).isFalse();

        // verify queue
        final JsonObject queue = usage.getQueue(queueName);
        assertThat(queue).isNotNull();
        assertThat(queue.getString("name")).isEqualTo(queueName);
        assertThat(queue.getBoolean("auto_delete")).isEqualTo(queueAutoDelete);
        assertThat(queue.getBoolean("durable")).isEqualTo(queueDurable);
        assertThat(queue.getBoolean("exclusive")).isEqualTo(queueExclusive);

        final JsonObject queueArguments = queue.getJsonObject("arguments");
        assertThat(queueArguments).isNotNull();
        assertThat(queueArguments.getString("x-dead-letter-exchange")).isEqualTo(dlxName);
        assertThat(queueArguments.getString("x-dead-letter-routing-key")).isEqualTo(dlxRoutingKey);
        assertThat(queueArguments.getLong("x-message-ttl")).isEqualTo(queueTtl);

        // verify dlq
        final JsonObject dlq = usage.getQueue(dlqName);
        assertThat(dlq).isNotNull();
        assertThat(dlq.getString("name")).isEqualTo(dlqName);
        assertThat(dlq.getBoolean("auto_delete")).isFalse();
        assertThat(dlq.getBoolean("durable")).isTrue();
        assertThat(dlq.getBoolean("exclusive")).isFalse();

        final JsonObject dlqArguments = dlq.getJsonObject("arguments");
        assertThat(dlqArguments.fieldNames()).isNotNull();
        assertThat(dlqArguments.getString("x-queue-type")).isEqualTo(dlqQueueType);
        assertThat(dlqArguments.getString("x-queue-mode")).isEqualTo(dlqQueueMode);
        assertThat(dlqArguments.getString("x-dead-letter-exchange")).isEqualTo(dlqDlx);
        assertThat(dlqArguments.getString("x-dead-letter-routing-key")).isEqualTo(dlqDlxRoutingKey);
        assertThat(dlqArguments.getLong("x-message-ttl")).isEqualTo(dlqTtl);

        // verify bindings
        final JsonArray queueBindings = usage.getBindings(exchangeName, queueName);
        assertThat(queueBindings.size()).isEqualTo(2);

        final List<?> bindings = queueBindings.stream()
                .sorted(Comparator.comparing(x -> ((JsonObject) x).getString("routing_key")))
                .collect(Collectors.toList());

        final JsonObject binding1 = (JsonObject) bindings.get(0);
        assertThat(binding1).isNotNull();
        assertThat(binding1.getString("source")).isEqualTo(exchangeName);
        assertThat(binding1.getString("vhost")).isEqualTo("/");
        assertThat(binding1.getString("destination")).isEqualTo(queueName);
        assertThat(binding1.getString("destination_type")).isEqualTo("queue");
        assertThat(binding1.getString("routing_key")).isEqualTo("normal");

        final JsonObject binding2 = (JsonObject) bindings.get(1);
        assertThat(binding2).isNotNull();
        assertThat(binding2.getString("source")).isEqualTo(exchangeName);
        assertThat(binding2.getString("vhost")).isEqualTo("/");
        assertThat(binding2.getString("destination")).isEqualTo(queueName);
        assertThat(binding2.getString("destination_type")).isEqualTo("queue");
        assertThat(binding2.getString("routing_key")).isEqualTo("urgent");

        // verify dlq bindings
        final JsonArray dlqBindings = usage.getBindings(dlxName, dlqName);
        assertThat(dlqBindings.size()).isEqualTo(1);

        final JsonObject dlqBinding1 = (JsonObject) dlqBindings.getJsonObject(0);
        assertThat(dlqBinding1).isNotNull();
        assertThat(dlqBinding1.getString("source")).isEqualTo(dlxName);
        assertThat(dlqBinding1.getString("vhost")).isEqualTo("/");
        assertThat(dlqBinding1.getString("destination")).isEqualTo(dlqName);
        assertThat(dlqBinding1.getString("destination_type")).isEqualTo("queue");
        assertThat(dlqBinding1.getString("routing_key")).isEqualTo(dlxRoutingKey);
    }

    /**
     * Verifies that Exchanges, Queues and Bindings are correctly declared as a result of
     * incoming connector configuration that specifies Quorum/Delivery limit overrides.
     */
    @Test
    void testIncomingDeclarationsWithQuorum() throws Exception {

        final boolean queueDurable = true;
        final String queueType = "quorum";
        final long queueDeliveryLimit = 10;

        weld.addBeanClass(IncomingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.queue.durable", queueDurable)
                .put("mp.messaging.incoming.data.queue.x-queue-type", queueType)
                .put("mp.messaging.incoming.data.queue.x-delivery-limit", queueDeliveryLimit)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        // verify queue
        final JsonObject queue = usage.getQueue(queueName);
        assertThat(queue).isNotNull();
        assertThat(queue.getString("name")).isEqualTo(queueName);
        assertThat(queue.getBoolean("durable")).isEqualTo(queueDurable);

        final JsonObject queueArguments = queue.getJsonObject("arguments");
        assertThat(queueArguments).isNotNull();
        assertThat(queueArguments.getString("x-queue-type")).isEqualTo(queueType);
        assertThat(queueArguments.getLong("x-delivery-limit")).isEqualTo(queueDeliveryLimit);
    }

    /**
     * Verifies that messages can be sent to RabbitMQ.
     */
    @Test
    void testSendingMessagesToRabbitMQ() throws InterruptedException {
        final String routingKey = "normal";

        CountDownLatch latch = new CountDownLatch(10);
        usage.consumeIntegers(exchangeName, routingKey, v -> latch.countDown());

        weld.addBeanClass(ProducingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", false)
                .put("mp.messaging.outgoing.sink.default-routing-key", routingKey)
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        assertThat(latch.await(3, TimeUnit.MINUTES)).isTrue();
    }

    /**
     * Verifies that messages can be sent to RabbitMQ with publish confirms.
     */
    @Test
    void testSendingMessagesToRabbitMQPublishConfirms() throws InterruptedException {
        final String routingKey = "normal";

        List<Long> receivedTags = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(10);
        usage.consume(exchangeName, routingKey, v -> {
            receivedTags.add(v.envelope().getDeliveryTag());
            latch.countDown();
        });

        weld.addBeanClasses(ProducingBean.class, DeliveryTagInterceptor.class);

        new MapBasedConfig()
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", false)
                .put("mp.messaging.outgoing.sink.default-routing-key", routingKey)
                .put("mp.messaging.outgoing.sink.publish-confirms", true)
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        assertThat(latch.await(3, TimeUnit.MINUTES)).isTrue();

        DeliveryTagInterceptor interceptor = get(container, DeliveryTagInterceptor.class);
        await().untilAsserted(() -> assertThat(interceptor.getDeliveryTags())
                .hasSizeGreaterThanOrEqualTo(10)
                .containsAll(receivedTags));
    }

    @ApplicationScoped
    static class DeliveryTagInterceptor implements OutgoingInterceptor {

        List<Long> deliveryTags = new CopyOnWriteArrayList<>();

        List<Long> deliveryTagsNack = new CopyOnWriteArrayList<>();

        @Override
        public void onMessageAck(Message<?> message) {
            message.getMetadata(OutgoingMessageMetadata.class).ifPresent(m -> deliveryTags.add((long) m.getResult()));
        }

        @Override
        public void onMessageNack(Message<?> message, Throwable failure) {
            message.getMetadata(OutgoingMessageMetadata.class)
                    .ifPresent(m -> deliveryTagsNack.add(((Integer) message.getPayload()).longValue()));
        }

        public List<Long> getDeliveryTags() {
            return deliveryTags;
        }

        public List<Long> getDeliveryTagsNack() {
            return deliveryTagsNack;
        }

        public int numberOfProcessedMessage() {
            return deliveryTags.size() + deliveryTagsNack.size();
        }
    }

    /**
     * Verifies that messages can be sent to RabbitMQ with publish confirms and nack handling.
     */
    @Test
    void testSendingMessagesToRabbitMQPublishConfirmsWithNack() throws InterruptedException {
        final String routingKey = "normal";

        usage.prepareNackQueue(exchangeName, routingKey);

        weld.addBeanClasses(ProducingBean.class, DeliveryTagInterceptor.class);

        new MapBasedConfig()
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", false)
                .put("mp.messaging.outgoing.sink.default-routing-key", routingKey)
                .put("mp.messaging.outgoing.sink.publish-confirms", true)
                .put("mp.messaging.outgoing.sink.retry-on-fail-attempts", 0)
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        DeliveryTagInterceptor interceptor = get(container, DeliveryTagInterceptor.class);
        await().until(() -> interceptor.numberOfProcessedMessage() == 10);

        assertThat(interceptor.getDeliveryTags())
                .hasSizeBetween(1, 2);

        assertThat(interceptor.getDeliveryTagsNack())
                .hasSizeBetween(8, 9);
    }

    /**
     * Verifies that null payloads can be sent to RabbitMQ.
     */
    @Test
    void testSendingNullPayloadsToRabbitMQ() throws InterruptedException {
        final String routingKey = "normal";

        CountDownLatch latch = new CountDownLatch(10);
        usage.consume(exchangeName, routingKey, v -> latch.countDown());

        weld.addBeanClass(NullProducingBean.class);

        new MapBasedConfig()
                .put("mp.messaging.outgoing.sink.exchange.name", exchangeName)
                .put("mp.messaging.outgoing.sink.exchange.declare", false)
                .put("mp.messaging.outgoing.sink.default-routing-key", routingKey)
                .put("mp.messaging.outgoing.sink.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.outgoing.sink.host", host)
                .put("mp.messaging.outgoing.sink.port", port)
                .put("mp.messaging.outgoing.sink.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        assertThat(latch.await(3, TimeUnit.MINUTES)).isTrue();
    }

    /**
     * Verifies that messages can be received from RabbitMQ.
     */
    @Test
    void testReceivingMessagesFromRabbitMQ() {
        final String routingKey = "xyzzy";
        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.durable", false)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.durable", false)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        weld.addBeanClass(ConsumptionBean.class);

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
        ConsumptionBean bean = get(container, ConsumptionBean.class);

        await().until(() -> isRabbitMQConnectorAvailable(container));

        List<Integer> list = bean.getResults();
        assertThat(list).isEmpty();

        AtomicInteger counter = new AtomicInteger();
        usage.produceTenIntegers(exchangeName, queueName, routingKey, counter::getAndIncrement);

        await().until(() -> list.size() >= 10);
        assertThat(list).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
    }

    /**
     * Verifies that messages can be received from RabbitMQ with invalid content type.
     */
    @Test
    void testReceivingMessagesFromRabbitMQWithInvalidContentType() {
        final String routingKey = "xyzzy";
        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.durable", false)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.durable", false)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        weld.addBeanClass(ConsumptionBean.class);

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
        ConsumptionBean bean = get(container, ConsumptionBean.class);

        await().until(() -> isRabbitMQConnectorAvailable(container));

        List<Integer> list = bean.getResults();
        assertThat(list).isEmpty();

        AtomicInteger counter = new AtomicInteger();
        usage.produce(exchangeName, queueName, routingKey, 10, counter::getAndIncrement, "application/invalid");
        await().until(() -> list.size() >= 10);
        assertThat(bean.getTypeCasts()).isEqualTo(10);
        assertThat(list).containsOnly(0);
    }

    /**
     * Verifies that message's content_type can be overridden.
     */
    @Test
    void testReceivingMessagesFromRabbitMQWithOverriddenContentType() {
        final String routingKey = "xyzzy";
        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.durable", false)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.durable", false)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.incoming.data.content-type-override", HttpHeaderValues.TEXT_PLAIN.toString())
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        weld.addBeanClass(ConsumptionBean.class);

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
        ConsumptionBean bean = get(container, ConsumptionBean.class);

        await().until(() -> isRabbitMQConnectorAvailable(container));

        List<Integer> list = bean.getResults();
        assertThat(list).isEmpty();

        AtomicInteger counter = new AtomicInteger();
        usage.produce(exchangeName, queueName, routingKey, 10, counter::getAndIncrement, "application/invalid");
        await().until(() -> list.size() >= 10);
        assertThat(bean.getTypeCasts()).isEqualTo(0);
        assertThat(list).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
    }

    /**
     * Verifies that default exchange name can be set with ("").
     */
    @Test
    void testDefaultExchangeName() {
        final String exchangeName = "\"\"";
        final String queueName = "q5";
        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.incoming.data.content-type-override", HttpHeaderValues.TEXT_PLAIN.toString())
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        weld.addBeanClass(ConsumptionBean.class);

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
        ConsumptionBean bean = get(container, ConsumptionBean.class);

        await().until(() -> isRabbitMQConnectorAvailable(container));

        List<Integer> list = bean.getResults();
        assertThat(list).isEmpty();

        AtomicInteger counter = new AtomicInteger();
        usage.produce("", queueName, queueName, 10, counter::getAndIncrement, "application/invalid");
        await().until(() -> list.size() >= 10);
        assertThat(bean.getTypeCasts()).isEqualTo(0);
        assertThat(list).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
    }

    /**
     * Verifies that messages can be requeued by RabbitMQ.
     */
    @Test
    void testNackWithRejectAndRequeue() {
        final String dlxName = "dlx6";
        final String dlqName = "dlq6";
        final String routingKey = "xyzzy";
        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.durable", false)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.x-queue-type", "quorum")
                .put("mp.messaging.incoming.data.queue.x-delivery-limit", 2)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.incoming.data.failure-strategy", RabbitMQFailureHandler.Strategy.REJECT)
                .put("mp.messaging.incoming.data.auto-bind-dlq", true)
                .put("mp.messaging.incoming.data.dead-letter-exchange", dlxName)
                .put("mp.messaging.incoming.data.dead-letter-queue-name", dlqName)
                .put("mp.messaging.incoming.data.dlx.declare", true)
                .put("mp.messaging.incoming.data-dlq.exchange.name", dlxName)
                .put("mp.messaging.incoming.data-dlq.exchange.type", "direct")
                .put("mp.messaging.incoming.data-dlq.queue.name", dlqName)
                .put("mp.messaging.incoming.data-dlq.routing-keys", routingKey)
                .put("mp.messaging.incoming.data-dlq.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data-dlq.host", host)
                .put("mp.messaging.incoming.data-dlq.port", port)
                .put("mp.messaging.incoming.data-dlq.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        weld.addBeanClass(RequeueFirstDeliveryBean.class);

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
        RequeueFirstDeliveryBean bean = get(container, RequeueFirstDeliveryBean.class);

        await().until(() -> isRabbitMQConnectorAvailable(container));

        List<Integer> list = bean.getResults();
        assertThat(list).isEmpty();

        List<Integer> redelivered = bean.getRedelivered();
        assertThat(redelivered).isEmpty();

        List<Integer> dlqList = bean.getDlqResults();
        assertThat(dlqList).isEmpty();

        AtomicInteger counter = new AtomicInteger();
        usage.produceTenIntegers(exchangeName, queueName, routingKey, counter::getAndIncrement);

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(list)
                    .hasSizeGreaterThanOrEqualTo(30)
                    .containsExactlyInAnyOrder(
                            1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                            1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                            1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
            assertThat(redelivered).containsExactlyInAnyOrder(
                    1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                    1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
            assertThat(dlqList).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        });
    }

    /**
     * Verifies that the requeue failure strategy honours the delivery limit of a quorum queue.
     * <p>
     * Since RabbitMQ 4.3, a message requeued with {@code basic.nack} is not counted as a failed delivery, so it
     * would never reach the delivery limit and never be dead-lettered.
     */
    @Test
    void testRequeueFailureStrategyReachesDeliveryLimit() {
        final String dlxName = "dlx7";
        final String dlqName = "dlq7";
        final String routingKey = "xyzzy";
        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.durable", false)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.x-queue-type", "quorum")
                .put("mp.messaging.incoming.data.queue.x-delivery-limit", 2)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("mp.messaging.incoming.data.failure-strategy", RabbitMQFailureHandler.Strategy.REQUEUE)
                .put("mp.messaging.incoming.data.auto-bind-dlq", true)
                .put("mp.messaging.incoming.data.dead-letter-exchange", dlxName)
                .put("mp.messaging.incoming.data.dead-letter-queue-name", dlqName)
                .put("mp.messaging.incoming.data.dlx.declare", true)
                .put("mp.messaging.incoming.data-dlq.exchange.name", dlxName)
                .put("mp.messaging.incoming.data-dlq.exchange.type", "direct")
                .put("mp.messaging.incoming.data-dlq.queue.name", dlqName)
                .put("mp.messaging.incoming.data-dlq.routing-keys", routingKey)
                .put("mp.messaging.incoming.data-dlq.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data-dlq.host", host)
                .put("mp.messaging.incoming.data-dlq.port", port)
                .put("mp.messaging.incoming.data-dlq.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        weld.addBeanClass(RequeueOnFailureBean.class);

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
        RequeueOnFailureBean bean = get(container, RequeueOnFailureBean.class);

        List<Integer> list = bean.getResults();
        List<Integer> dlqList = bean.getDlqResults();

        AtomicInteger counter = new AtomicInteger();
        usage.produceTenIntegers(exchangeName, queueName, routingKey, counter::getAndIncrement);

        // Each message is delivered once, requeued twice, then dead-lettered
        await().atMost(20, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(dlqList).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
        assertThat(list).containsExactlyInAnyOrder(
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9,
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9,
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    }

    /**
     * Verifies that consumer arguments can be set.
     */
    @Test
    void testConsumerArguments() {
        final String routingKey = "xyzzy";
        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.consumer-arguments", "x-priority:10")
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        weld.addBeanClass(ConsumptionBean.class);

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));
        ConsumptionBean bean = container.getBeanManager().createInstance().select(ConsumptionBean.class).get();

        await().until(() -> isRabbitMQConnectorAvailable(container));

        List<Integer> list = bean.getResults();
        assertThat(list).isEmpty();

        AtomicInteger counter = new AtomicInteger();
        usage.produceTenIntegers(exchangeName, queueName, routingKey, counter::getAndIncrement);
        await().until(() -> list.size() >= 10);
        assertThat(bean.getTypeCasts()).isEqualTo(0);
        assertThat(list).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        await().untilAsserted(() -> {
            JsonArray consumerDetails = usage.getQueue(queueName).getJsonArray("consumer_details");
            assertThat(consumerDetails).isNotEmpty();
            assertThat(consumerDetails.getJsonObject(0)
                    .getJsonObject("arguments")
                    .getInteger("x-priority")).isEqualTo(10);
        });
    }

    @Test
    void testSharedConnectionMultipleIncomingChannelsGetDistinctContexts() throws Exception {
        final String routingKey1 = "ctx1";
        final String routingKey2 = "ctx2";
        final String queueName2 = queueName + "-2";

        weld.addBeanClass(DualIncomingContextBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data1.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data1.exchange.declare", true)
                .put("mp.messaging.incoming.data1.queue.name", queueName)
                .put("mp.messaging.incoming.data1.queue.declare", true)
                .put("mp.messaging.incoming.data1.routing-keys", routingKey1)
                .put("mp.messaging.incoming.data1.shared-connection-name", "shared-connection")
                .put("mp.messaging.incoming.data1.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data1.host", host)
                .put("mp.messaging.incoming.data1.port", port)
                .put("mp.messaging.incoming.data1.tracing.enabled", false)
                .put("mp.messaging.incoming.data2.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data2.exchange.declare", true)
                .put("mp.messaging.incoming.data2.queue.name", queueName2)
                .put("mp.messaging.incoming.data2.queue.declare", true)
                .put("mp.messaging.incoming.data2.routing-keys", routingKey2)
                .put("mp.messaging.incoming.data2.shared-connection-name", "shared-connection")
                .put("mp.messaging.incoming.data2.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data2.host", host)
                .put("mp.messaging.incoming.data2.port", port)
                .put("mp.messaging.incoming.data2.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        DualIncomingContextBean bean = get(container, DualIncomingContextBean.class);

        await().until(() -> {
            JsonObject queue1 = usage.getQueue(queueName);
            JsonObject queue2 = usage.getQueue(queueName2);
            return queue1 != null && queue1.getInteger("consumers", 0) > 0
                    && queue2 != null && queue2.getInteger("consumers", 0) > 0;
        });

        usage.produce(exchangeName, queueName, routingKey1, 1, () -> 1);
        usage.produce(exchangeName, queueName2, routingKey2, 1, () -> 2);

        assertThat(bean.awaitMessages(10, TimeUnit.SECONDS)).isTrue();

        assertThat(bean.isEventLoop1()).isTrue();
        assertThat(bean.isEventLoop2()).isTrue();
        assertThat(bean.getContext1()).isNotSameAs(bean.getContext2());

        await().untilAsserted(() -> {
            JsonArray connections = usage.getConnections();
            assertThat(connections).isNotNull();

            List<String> sharedConnectionNames = connections.stream()
                    .map(JsonObject.class::cast)
                    .map(RabbitMQTest::getConnectionName)
                    .filter(name -> name != null && name.startsWith("shared-connection"))
                    .distinct()
                    .collect(Collectors.toList());
            assertThat(sharedConnectionNames).hasSize(1);
        });
    }

    @Test
    void testNonSharedIncomingUsesEventLoopContext() throws InterruptedException {
        final String routingKey = "nonshared";

        weld.addBeanClass(IncomingContextBean.class);

        new MapBasedConfig()
                .put("mp.messaging.incoming.data.exchange.name", exchangeName)
                .put("mp.messaging.incoming.data.exchange.declare", true)
                .put("mp.messaging.incoming.data.queue.name", queueName)
                .put("mp.messaging.incoming.data.queue.declare", true)
                .put("mp.messaging.incoming.data.routing-keys", routingKey)
                .put("mp.messaging.incoming.data.connector", RabbitMQConnector.CONNECTOR_NAME)
                .put("mp.messaging.incoming.data.host", host)
                .put("mp.messaging.incoming.data.port", port)
                .put("mp.messaging.incoming.data.tracing.enabled", false)
                .put("rabbitmq-username", username)
                .put("rabbitmq-password", password)
                .put("rabbitmq-reconnect-attempts", 0)
                .write();

        SmallRyeConfigTestUtil.installConfig();
        container = weld.initialize();
        await().until(() -> isRabbitMQConnectorAvailable(container));

        IncomingContextBean bean = get(container, IncomingContextBean.class);

        await().until(() -> {
            JsonObject queue = usage.getQueue(queueName);
            return queue != null && queue.getInteger("consumers", 0) > 0;
        });

        usage.produce(exchangeName, queueName, routingKey, 1, () -> 1);

        assertThat(bean.awaitMessage(10, TimeUnit.SECONDS)).isTrue();
        assertThat(bean.getMessageContext()).isNotNull();
        assertThat(bean.isEventLoopContext()).isTrue();
    }

}
