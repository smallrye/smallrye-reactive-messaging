package io.smallrye.reactive.messaging.rabbitmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.rabbitmq.client.Address;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import io.smallrye.reactive.messaging.rabbitmq.internals.RabbitMQClientHelper;
import io.smallrye.reactive.messaging.test.common.config.MapBasedConfig;
import io.vertx.mutiny.core.Vertx;

/**
 * The {@code addresses} attribute lists the nodes of a cluster and overrides {@code host} and {@code port}.
 */
public class RabbitMQAddressesTest {

    /**
     * Records which {@code newConnection} overload the holder calls, without a broker.
     */
    static class RecordingConnectionFactory extends ConnectionFactory {
        final List<Address[]> addressCalls = new ArrayList<>();
        int hostCalls;

        @Override
        public Connection newConnection(String connectionName) {
            hostCalls++;
            return mock(Connection.class);
        }

        @Override
        public Connection newConnection(Address[] addresses, String connectionName) {
            addressCalls.add(addresses);
            return mock(Connection.class);
        }
    }

    private static Connection connect(RecordingConnectionFactory factory, Address[] addresses) {
        Vertx vertx = Vertx.vertx();
        try {
            ConnectionHolder holder = new ConnectionHolder(factory, "test-channel", "test-connection", vertx, 0, 10,
                    addresses);
            return holder.connect().await().indefinitely();
        } finally {
            vertx.closeAndAwait();
        }
    }

    @Test
    public void connectsToTheConfiguredAddresses() {
        RecordingConnectionFactory factory = new RecordingConnectionFactory();
        Address[] addresses = Address.parseAddresses("192.0.2.11:5672,192.0.2.12:5672,192.0.2.13:5673");

        assertThat(connect(factory, addresses)).isNotNull();

        assertThat(factory.hostCalls).isZero();
        assertThat(factory.addressCalls).hasSize(1);
        assertThat(factory.addressCalls.get(0)).containsExactly(addresses);
    }

    @Test
    public void connectsToHostAndPortWithoutAddresses() {
        RecordingConnectionFactory factory = new RecordingConnectionFactory();

        assertThat(connect(factory, null)).isNotNull();

        assertThat(factory.hostCalls).isEqualTo(1);
        assertThat(factory.addressCalls).isEmpty();
    }

    private static RabbitMQConnectorCommonConfiguration config(MapBasedConfig config) {
        return new RabbitMQConnectorCommonConfiguration(config.with("channel-name", "test-channel"));
    }

    @Test
    public void resolvesTheAddressesAttribute() {
        Address[] addresses = RabbitMQClientHelper.resolveAddresses(
                config(new MapBasedConfig().with("addresses", "192.0.2.11:5672,192.0.2.12")));

        assertThat(addresses).extracting(Address::toString).containsExactly("192.0.2.11:5672", "192.0.2.12");
        assertThat(RabbitMQClientHelper.resolveAddresses(config(new MapBasedConfig()))).isNull();
    }

    @Test
    public void differentAddressesGiveDifferentFingerprints() {
        ConnectionFactory factory = new ConnectionFactory();

        String clusterA = RabbitMQClientHelper.computeConnectionFingerprint(factory,
                Address.parseAddresses("192.0.2.11:5672,192.0.2.12:5672"));
        String clusterB = RabbitMQClientHelper.computeConnectionFingerprint(factory,
                Address.parseAddresses("192.0.2.21:5672,192.0.2.22:5672"));

        assertThat(clusterA).isNotEqualTo(clusterB);
        // without the attribute the fingerprint is the one computed before
        assertThat(RabbitMQClientHelper.computeConnectionFingerprint(factory, null))
                .isEqualTo(RabbitMQClientHelper.computeConnectionFingerprint(factory));
    }
}
