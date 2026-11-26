package io.smallrye.reactive.messaging.providers.i18n;

import java.lang.invoke.MethodHandles;
import java.time.Duration;
import java.util.Set;

import jakarta.enterprise.inject.spi.Bean;

import org.jboss.logging.BasicLogger;
import org.jboss.logging.Logger;
import org.jboss.logging.annotations.Cause;
import org.jboss.logging.annotations.LogMessage;
import org.jboss.logging.annotations.Message;
import org.jboss.logging.annotations.MessageLogger;
import org.jboss.logging.annotations.Once;

import io.smallrye.reactive.messaging.providers.wiring.Wiring;

@MessageLogger(projectCode = "SRMSG", length = 5)
public interface ProviderLogging extends BasicLogger {

    // 00200-00299 (logging)

    ProviderLogging log = Logger.getMessageLogger(MethodHandles.lookup(), ProviderLogging.class,
            "io.smallrye.reactive.messaging.provider");

    @LogMessage(level = Logger.Level.ERROR)
    @Message(id = 200, value = "The method %s has thrown an exception")
    void methodException(String methodAsString, @Cause Throwable cause);

    @LogMessage(level = Logger.Level.ERROR)
    @Message(id = 201, value = "Error caught while processing a message in method %s")
    void messageProcessingException(String methodAsString, @Cause Throwable cause);

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 202, value = "Created new Vertx instance")
    void vertXInstanceCreated();

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 203, value = "Created worker pool named %s with concurrency of %d")
    void workerPoolCreated(String workerName, Integer count);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 204, value = "Multiple publisher found for %s, using the merge policy `ONE` takes the first found")
    void multiplePublisherFound(String source);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 205, value = "Strict mode enabled")
    void strictModeEnabled();

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 206, value = "Scanning Type: %s")
    void scanningType(Class<?> javaClass);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 207, value = "%s")
    void reportWiringFailures(String message);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 208, value = "The connector '%s' has no downstreams")
    void connectorWithoutDownstream(Wiring.Component component);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 209, value = "Beginning graph resolution, number of components detected: %d")
    void startGraphResolution(int size);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 210, value = "Graph resolution completed in %d ns")
    void completedGraphResolution(long duration);

    @LogMessage(level = Logger.Level.ERROR)
    @Message(id = 211, value = "Unable to create invoker instance of %s")
    void unableToCreateInvoker(Class<?> invokerClass, @Cause Throwable t);

    @LogMessage(level = Logger.Level.ERROR)
    @Message(id = 212, value = "Unable to initialize mediator: %s")
    void unableToInitializeMediator(String methodAsString, @Cause Throwable t);

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 224, value = "Analyzing mediator bean: %s")
    void analyzingMediatorBean(Bean<?> bean);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 226, value = "Found incoming connectors: %s")
    void foundIncomingConnectors(Set<String> connectors);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 227, value = "Found outgoing connectors: %s")
    void foundOutgoingConnectors(Set<String> connectors);

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 228, value = "No MicroProfile Config found, skipping")
    void skippingMPConfig();

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 229, value = "Channel manager initializing...")
    void channelManagerInitializing();

    @LogMessage(level = Logger.Level.ERROR)
    @Message(id = 230, value = "Unable to create the publisher or subscriber during initialization")
    void unableToCreatePublisherOrSubscriber(@Cause Throwable t);

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 231, value = "Incoming channel `%s` disabled by configuration")
    void incomingChannelDisabled(String channel);

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 232, value = "Outgoing channel `%s` disabled by configuration")
    void outgoingChannelDisabled(String channel);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 233, value = "Unable to extract the ingested payload type for method `%s`, the reason is: %s")
    void unableToExtractIngestedPayloadType(String method, String reason);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 234, value = "Failed to emit a Message to the channel")
    void failureEmittingMessage(@Cause Throwable t);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 235, value = "Beginning materialization")
    void startMaterialization();

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 236, value = "Materialization completed in %d ns")
    void materializationCompleted(long duration);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 237, value = "Use of @jakarta.inject.Named in Reactive Messaging is deprecated, use @io.smallrye.common.annotation.Identifier instead")
    @Once
    void deprecatedNamed();

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 238, value = "No ExecutionHolder, disabling @Blocking support")
    void noExecutionHolderDisablingBlockingSupport();

    @Message(id = 239, value = "Cannot specify both client-options-name and client-ssl-context-name")
    IllegalStateException cannotSpecifyBothClientOptionsNameAndClientSslContextName();

    @Message(id = 240, value = "Could not find an SSLContext bean with the @Identifier=%s")
    IllegalStateException couldFindSslContextWithIdentifier(String sslContextIdentifier);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 241, value = "Pausing polling messages for channel %s, queue size %s >= %s")
    void pausingRequestingMessages(String channel, int size, int maxQueueSize);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 242, value = "Resuming polling messages for channel %s, queue size %s <= %s")
    void resumingRequestingMessages(String channel, int size, int halfMaxQueueSize);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 243, value = "Processing method '%s' annotated with @Acknowledgement(POST_PROCESSING), but may not be compatible with post-processing acknowledgement management. You may experience duplicate (negative-)acknowledgement of messages.")
    void postProcessingNotFullySupported(String methodAsString);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 244, value = "Trying to get Vertx instance using Identifier qualifier: %s.")
    void vertxFromCDIQualifier(String cdiQualifier);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 245, value = "Unable to extract the payload of an incoming message to convert it to %s, the message is nacked")
    void unableToExtractPayload(String targetType, @Cause Throwable cause);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 246, value = "The nack of a message whose payload could not be extracted has failed, skipping the message")
    void nackFailedAfterPayloadExtractionFailure(@Cause Throwable cause);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 247, value = "Method '%s' consumes the connector-specific message type '%s', which is deprecated: "
            + "consume `Message<T>` and read the connector metadata, or inject the payload and the metadata instead")
    void consumingSpecificMessageType(String method, String messageType);

    @LogMessage(level = Logger.Level.INFO)
    @Message(id = 248, value = "Graceful shutdown of channel '%s' does not wait for in-flight messages: method '%s' never "
            + "acknowledges them (Acknowledgment.Strategy.NONE). The channel is still paused on shutdown")
    void inFlightTrackingDisabled(String channel, String method);

    @LogMessage(level = Logger.Level.ERROR)
    @Message(id = 249, value = "Method '%s' consumes the message type '%s', but received a '%s' that no converter "
            + "converts to it: the messages are negatively acknowledged. Messages lose their connector type when they "
            + "are intercepted (graceful shutdown tracking, observation, interceptors): the connector must provide a "
            + "`MessageConverter` restoring it. Consume `Message<T>` and read the connector metadata instead, or disable "
            + "`graceful-shutdown` on the channel")
    void messageTypeNotRestored(String method, String messageType, String received);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 250, value = "Error preparing close of incoming channels")
    void prepareCloseIncomingFailed(@Cause Throwable cause);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 251, value = "Error preparing close of outgoing channels")
    void prepareCloseOutgoingFailed(@Cause Throwable cause);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 252, value = "Error closing incoming channels")
    void closeIncomingFailed(@Cause Throwable cause);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 253, value = "Error closing outgoing channels")
    void closeOutgoingFailed(@Cause Throwable cause);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 254, value = "Error terminating connectors")
    void terminateConnectorsFailed(@Cause Throwable cause);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 255, value = "Failed to drain channel '%s'")
    void drainFailed(String channel, @Cause Throwable cause);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 256, value = "Draining channel '%s' (in flight: %s, timeout: %s)")
    void drainingChannel(String channel, String inFlight, Duration timeout);

    @LogMessage(level = Logger.Level.DEBUG)
    @Message(id = 257, value = "Channel '%s' drained in %d ms")
    void channelDrained(String channel, long millis);

    @LogMessage(level = Logger.Level.ERROR)
    @Message(id = 258, value = "Error in channel binding subscription")
    void channelBindingSubscriptionError(@Cause Throwable t);

    @LogMessage(level = Logger.Level.WARN)
    @Message(id = 259, value = "Draining channel '%s' timed out after %s, shutting down with in-flight messages (in flight: %s)")
    void drainTimedOut(String channel, Duration timeout, String inFlight);

}
