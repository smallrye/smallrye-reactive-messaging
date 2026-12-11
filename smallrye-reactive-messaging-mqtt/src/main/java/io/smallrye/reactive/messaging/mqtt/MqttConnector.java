package io.smallrye.reactive.messaging.mqtt;

import static io.smallrye.reactive.messaging.annotations.ConnectorAttribute.Direction.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Flow;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.spi.Connector;

import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.ClientCustomizer;
import io.smallrye.reactive.messaging.annotations.ConnectorAttribute;
import io.smallrye.reactive.messaging.connector.InboundConnector;
import io.smallrye.reactive.messaging.connector.OutboundConnector;
import io.smallrye.reactive.messaging.health.HealthReport;
import io.smallrye.reactive.messaging.health.HealthReporter;
import io.smallrye.reactive.messaging.mqtt.session.MqttClientSessionOptions;
import io.smallrye.reactive.messaging.providers.connectors.ExecutionHolder;
import io.vertx.mutiny.core.Vertx;

@ApplicationScoped
@Connector(MqttConnector.CONNECTOR_NAME)
@ConnectorAttribute(name = "client-id", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the client identifier")
@ConnectorAttribute(name = "auto-generated-client-id", type = "boolean", direction = INCOMING_AND_OUTGOING, description = "Set if the MQTT client must generate clientId automatically", defaultValue = "true")
@ConnectorAttribute(name = "health-enabled", type = "boolean", direction = INCOMING_AND_OUTGOING, description = "Whether health reporting is enabled (default) or disabled", defaultValue = "true")
@ConnectorAttribute(name = "ssl", type = "boolean", direction = INCOMING_AND_OUTGOING, description = "Set whether SSL/TLS is enabled", defaultValue = "false")
@ConnectorAttribute(name = "ssl.hostname-verification-algorithm", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the hostname verifier algorithm for the TLS connection.Accepted values are `HTTPS`, `LDAPS`, and `NONE` (defaults). `NONE` disables the hostname verification.", defaultValue = "NONE")
@ConnectorAttribute(name = "ssl.keystore.type", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the keystore type [`pkcs12`, `jks`, `pem`]", defaultValue = "pkcs12")
@ConnectorAttribute(name = "ssl.keystore.location", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the keystore location. In case of `pem` type this is the server ca cert path")
@ConnectorAttribute(name = "ssl.keystore.password", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the keystore password. In case of `pem` type this is the key path")
@ConnectorAttribute(name = "ssl.truststore.type", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the truststore type [`pkcs12`, `jks`, `pem`]", defaultValue = "pkcs12")
@ConnectorAttribute(name = "ssl.truststore.location", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the truststore location. In case of `pem` type this is the client cert path")
@ConnectorAttribute(name = "ssl.truststore.password", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the truststore password. In case of `pem` type this is not necessary")
@ConnectorAttribute(name = "keep-alive-seconds", type = "int", description = "Set the keep alive timeout in seconds", defaultValue = "30", direction = INCOMING_AND_OUTGOING)
@ConnectorAttribute(name = "max-inflight-queue", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set max count of unacknowledged messages", defaultValue = "10")
@ConnectorAttribute(name = "auto-clean-session", type = "boolean", direction = INCOMING_AND_OUTGOING, description = "Set to start with a clean session (`true` by default)", defaultValue = "true")
@ConnectorAttribute(name = "will-flag", type = "boolean", direction = INCOMING_AND_OUTGOING, description = "Ignored: the will message is sent by the broker as soon as `will-topic` and `will-payload` are set", defaultValue = "false")
@ConnectorAttribute(name = "will-retain", type = "boolean", direction = INCOMING_AND_OUTGOING, description = "Set if the will message must be retained", defaultValue = "false")
@ConnectorAttribute(name = "will-qos", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set the QoS level for the will message", defaultValue = "0")
@ConnectorAttribute(name = "will-topic", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the topic of the will message, to be set together with `will-payload`")
@ConnectorAttribute(name = "will-payload", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the payload of the will message, to be set together with `will-topic`")
@ConnectorAttribute(name = "will-content-type", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the content type of the will payload (MQTT 5.0 only)")
@ConnectorAttribute(name = "will-response-topic", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the response topic of the will message (MQTT 5.0 only)")
@ConnectorAttribute(name = "will-delay-interval", type = "long", direction = INCOMING_AND_OUTGOING, description = "Set the will delay interval in seconds (MQTT 5.0 only)")
@ConnectorAttribute(name = "max-message-size", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set max MQTT message size in bytes", defaultValue = "8092")
@ConnectorAttribute(name = "reconnect-interval-seconds", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set the reconnect interval in seconds", defaultValue = "1")
@ConnectorAttribute(name = "username", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the username to connect to the server")
@ConnectorAttribute(name = "password", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the password to connect to the server")
@ConnectorAttribute(name = "connect-timeout-seconds", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set the connect timeout (in seconds)", defaultValue = "60")
@ConnectorAttribute(name = "trust-all", type = "boolean", direction = INCOMING_AND_OUTGOING, description = "Set whether all server certificates should be trusted", defaultValue = "false")
@ConnectorAttribute(name = "host", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the MQTT server host name/IP", mandatory = true)
@ConnectorAttribute(name = "port", type = "int", description = "Set the MQTT server port. Default to 8883 if ssl is enabled, or 1883 without ssl", direction = INCOMING_AND_OUTGOING)
@ConnectorAttribute(name = "server-name", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the SNI server name")
@ConnectorAttribute(name = "topic", type = "string", direction = INCOMING_AND_OUTGOING, description = "Set the MQTT topic. If not set, the channel name is used")
@ConnectorAttribute(name = "qos", type = "int", defaultValue = "0", direction = INCOMING_AND_OUTGOING, description = "Set the QoS level when subscribing to the topic or when sending a message (0, 1, or 2)")
@ConnectorAttribute(name = "mqtt-version", type = "int", defaultValue = "4", direction = INCOMING_AND_OUTGOING, description = "Set the MQTT protocol version (4 for 3.1.1 or 5 for 5.0)")
@ConnectorAttribute(name = "session-expiry-interval", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set the session expiry interval in seconds (MQTT 5.0 only)")
@ConnectorAttribute(name = "receive-maximum", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set the maximum number of QoS 1 and QoS 2 publications the client is willing to process concurrently (MQTT 5.0 only)")
@ConnectorAttribute(name = "topic-alias-maximum", type = "int", direction = INCOMING_AND_OUTGOING, description = "Set the highest value the client accepts as a topic alias sent by the broker (MQTT 5.0 only)")
@ConnectorAttribute(name = "client-options-name", direction = INCOMING_AND_OUTGOING, description = "The name of the MQTT Client Option bean (`io.smallrye.reactive.messaging.mqtt.session.MqttClientSessionOptions`) used to customize the MQTT client configuration", type = "string", alias = "mqtt-client-options-name")
@ConnectorAttribute(name = "no-local", type = "boolean", direction = INCOMING, description = "MQTT 5.0: if true, the server will not forward messages published by this client back to this client", defaultValue = "false")
@ConnectorAttribute(name = "retain-as-published", type = "boolean", direction = INCOMING, description = "MQTT 5.0: if true, the server keeps the retain flag as set by the publishing client", defaultValue = "false")
@ConnectorAttribute(name = "retain-handling", type = "int", direction = INCOMING, description = "MQTT 5.0: retain handling option (0=send on subscribe, 1=send if new subscription, 2=do not send)", defaultValue = "0")
@ConnectorAttribute(name = "subscription-identifier", type = "int", direction = INCOMING, description = "MQTT 5.0: subscription identifier to include in the SUBSCRIBE packet")
@ConnectorAttribute(name = "broadcast", description = "Whether or not the messages should be dispatched to multiple consumers", type = "boolean", direction = INCOMING, defaultValue = "false")
@ConnectorAttribute(name = "failure-strategy", type = "string", direction = INCOMING, description = "Specify the failure strategy to apply when a message produced from a MQTT message is nacked. Values can be `fail` (default), or `ignore`", defaultValue = "fail")
@ConnectorAttribute(name = "merge", direction = OUTGOING, description = "Whether the connector should allow multiple upstreams", type = "boolean", defaultValue = "false")
@ConnectorAttribute(name = "buffer-size", direction = INCOMING, description = "The size buffer of incoming messages waiting to be processed", type = "int", defaultValue = "128")
@ConnectorAttribute(name = "unsubscribe-on-disconnection", direction = INCOMING_AND_OUTGOING, description = "This flag restore the old behavior to unsubscribe from the broken on disconnection", type = "boolean", defaultValue = "false")
@ConnectorAttribute(name = "retain", direction = OUTGOING, description = "Whether the published message should be retained", type = "boolean", defaultValue = "false")
@ConnectorAttribute(name = "authentication-method", type = "string", direction = INCOMING_AND_OUTGOING, description = "MQTT 5.0: the authentication method for enhanced authentication")
public class MqttConnector implements InboundConnector, OutboundConnector, HealthReporter {

    static final String CONNECTOR_NAME = "smallrye-mqtt";

    @Inject
    ExecutionHolder executionHolder;

    @Inject
    @Any
    Instance<MqttClientSessionOptions> instances;

    @Inject
    @Any
    Instance<ClientCustomizer<MqttClientSessionOptions>> configCustomizers;

    @Inject
    @Any
    Instance<MqttClientSessionCustomizer> sessionCustomizers;

    private Vertx vertx;
    private final Map<String, MqttSource> sources = new ConcurrentHashMap<>();
    private final Map<String, MqttSink> sinks = new ConcurrentHashMap<>();

    @PostConstruct
    void init() {
        this.vertx = executionHolder.vertx();
    }

    @Override
    public Flow.Publisher<? extends Message<?>> getPublisher(Config config) {
        MqttConnectorIncomingConfiguration ic = new MqttConnectorIncomingConfiguration(config);
        MqttSource source = new MqttSource(vertx, ic, configCustomizers, instances, sessionCustomizers);
        sources.put(ic.getChannel(), source);
        return source.getSource();
    }

    @Override
    public Flow.Subscriber<? extends Message<?>> getSubscriber(Config config) {
        MqttConnectorOutgoingConfiguration oc = new MqttConnectorOutgoingConfiguration(config);
        MqttSink sink = new MqttSink(vertx, oc, configCustomizers, instances, sessionCustomizers);
        sinks.put(oc.getChannel(), sink);
        return sink.getSink();
    }

    @Override
    public HealthReport getStartup() {
        HealthReport.HealthReportBuilder builder = HealthReport.builder();
        for (MqttSource source : sources.values()) {
            source.isStarted(builder);
        }
        for (MqttSink sink : sinks.values()) {
            sink.isStarted(builder);
        }
        return builder.build();
    }

    @Override
    public HealthReport getReadiness() {
        HealthReport.HealthReportBuilder builder = HealthReport.builder();
        for (MqttSource source : sources.values()) {
            source.isReady(builder);
        }
        for (MqttSink sink : sinks.values()) {
            sink.isReady(builder);
        }
        return builder.build();

    }

    @Override
    public HealthReport getLiveness() {
        HealthReport.HealthReportBuilder builder = HealthReport.builder();
        for (MqttSource source : sources.values()) {
            source.isAlive(builder);
        }
        for (MqttSink sink : sinks.values()) {
            sink.isAlive(builder);
        }
        return builder.build();
    }

    @Override
    public Uni<Void> closeIncoming(String channel) {
        MqttSource source = sources.remove(channel);
        if (source == null) {
            return Uni.createFrom().voidItem();
        }
        return Uni.createFrom().completionStage(source.close().toCompletionStage());
    }

    @Override
    public Uni<Void> closeOutgoing(String channel) {
        MqttSink sink = sinks.remove(channel);
        if (sink == null) {
            return Uni.createFrom().voidItem();
        }
        return Uni.createFrom().completionStage(sink.close().toCompletionStage());
    }

    @Override
    public Uni<Void> terminate() {
        // Close the channels not closed one by one, then stop the clients still left.
        List<Uni<Void>> closing = new ArrayList<>();
        sources.values().forEach(source -> closing.add(Uni.createFrom().completionStage(source.close().toCompletionStage())));
        sinks.values().forEach(sink -> closing.add(Uni.createFrom().completionStage(sink.close().toCompletionStage())));
        sources.clear();
        sinks.clear();
        if (closing.isEmpty()) {
            return Uni.createFrom().completionStage(Clients.stopAll().toCompletionStage())
                    .onFailure().recoverWithNull()
                    .replaceWithVoid();
        }
        // Completed once the clients are stopped, so that nothing still uses them afterwards.
        return Uni.join().all(closing).andCollectFailures()
                .onFailure().recoverWithNull()
                .chain(() -> Uni.createFrom().completionStage(Clients.stopAll().toCompletionStage()))
                .onFailure().recoverWithNull()
                .replaceWithVoid();
    }

}
