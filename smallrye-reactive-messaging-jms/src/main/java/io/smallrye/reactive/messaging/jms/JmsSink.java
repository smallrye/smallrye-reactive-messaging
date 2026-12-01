package io.smallrye.reactive.messaging.jms;

import static io.smallrye.reactive.messaging.jms.JmsConnector.getDestination;
import static io.smallrye.reactive.messaging.jms.i18n.JmsExceptions.ex;
import static io.smallrye.reactive.messaging.jms.i18n.JmsLogging.log;

import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;

import jakarta.enterprise.inject.Instance;
import jakarta.jms.BytesMessage;
import jakarta.jms.DeliveryMode;
import jakarta.jms.Destination;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.JMSProducer;

import org.eclipse.microprofile.reactive.messaging.Message;

import io.opentelemetry.api.OpenTelemetry;
import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.jms.tracing.JmsOpenTelemetryInstrumenter;
import io.smallrye.reactive.messaging.jms.tracing.JmsTrace;
import io.smallrye.reactive.messaging.json.JsonMapping;
import io.smallrye.reactive.messaging.providers.helpers.MultiUtils;

class JmsSink {

    private final Flow.Subscriber<Message<?>> sink;
    private final JmsResourceHolder<JMSProducer> resourceHolder;

    private final JsonMapping jsonMapping;
    private final Executor executor;
    private final JmsOpenTelemetryInstrumenter jmsInstrumenter;
    private final boolean isTracingEnabled;
    private final boolean sessionSharingEnabled;
    private final String destinationName;
    private final String destinationType;
    private final int defaultDeliveryMode;
    private final long defaultDeliveryDelay;
    private final long defaultTimeToLive;
    private final int defaultPriority;

    JmsSink(JmsResourceHolder<JMSProducer> resourceHolder, JmsConnectorOutgoingConfiguration config,
            Instance<OpenTelemetry> openTelemetryInstance, JsonMapping jsonMapping,
            Executor executor) {
        this(resourceHolder, config, openTelemetryInstance, jsonMapping, executor, false);
    }

    JmsSink(JmsResourceHolder<JMSProducer> resourceHolder, JmsConnectorOutgoingConfiguration config,
            Instance<OpenTelemetry> openTelemetryInstance, JsonMapping jsonMapping,
            Executor executor, boolean sessionSharingEnabled) {
        this.sessionSharingEnabled = sessionSharingEnabled;
        this.isTracingEnabled = config.getTracingEnabled();

        String name = config.getDestination().orElseGet(config::getChannel);
        String type = config.getDestinationType();
        this.destinationName = name;
        this.destinationType = type;
        boolean retry = config.getRetry();
        int retryMaxRetries = config.getRetryMaxRetries();
        Duration retryInitialDelay = Duration.parse(config.getRetryInitialDelay());
        Duration retryMaxDelay = Duration.parse(config.getRetryMaxDelay());
        double retryJitter = config.getRetryJitter();
        this.defaultDeliveryMode = config.getDeliveryMode().map(v -> {
            if (v.equalsIgnoreCase("persistent")) {
                return DeliveryMode.PERSISTENT;
            } else if (v.equalsIgnoreCase("non_persistent")) {
                return DeliveryMode.NON_PERSISTENT;
            } else {
                throw ex.illegalArgumentInvalidDeliveryMode(v);
            }
        }).orElse(jakarta.jms.Message.DEFAULT_DELIVERY_MODE);
        this.defaultDeliveryDelay = config.getDeliveryDelay().orElse(jakarta.jms.Message.DEFAULT_DELIVERY_DELAY);
        this.defaultTimeToLive = config.getTtl().orElse(jakarta.jms.Message.DEFAULT_TIME_TO_LIVE);
        this.defaultPriority = config.getPriority().orElse(jakarta.jms.Message.DEFAULT_PRIORITY);
        this.resourceHolder = resourceHolder.configure(r -> getDestination(r.getContext(), name, type),
                r -> {
                    JMSContext context = r.getContext();
                    JMSProducer producer = context.createProducer();
                    config.getDisableMessageId().ifPresent(producer::setDisableMessageID);
                    config.getDisableMessageTimestamp().ifPresent(producer::setDisableMessageTimestamp);
                    config.getCorrelationId().ifPresent(producer::setJMSCorrelationID);
                    config.getReplyTo().ifPresent(rt -> {
                        String replyToDestinationType = config.getReplyToDestinationType();
                        Destination replyToDestination;
                        if (replyToDestinationType.equalsIgnoreCase("topic")) {
                            replyToDestination = context.createTopic(rt);
                        } else if (replyToDestinationType.equalsIgnoreCase("queue")) {
                            replyToDestination = context.createQueue(rt);
                        } else {
                            throw ex.illegalArgumentInvalidDestinationType(replyToDestinationType);
                        }
                        producer.setJMSReplyTo(replyToDestination);
                    });
                    return producer;
                });
        this.resourceHolder.getDestination();
        this.resourceHolder.getClient();
        this.jsonMapping = jsonMapping;
        this.executor = executor;

        if (isTracingEnabled) {
            jmsInstrumenter = JmsOpenTelemetryInstrumenter.createForSink(openTelemetryInstance);
        } else {
            jmsInstrumenter = null;
        }

        sink = MultiUtils.via(m -> m.onItem().transformToUniAndConcatenate(message -> send(this.resourceHolder, message)
                .onFailure(t -> {
                    log.terminalErrorOnChannel(name);
                    this.resourceHolder.close();
                    return retry;
                })
                .retry()
                .withJitter(retryJitter)
                .withBackOff(retryInitialDelay, retryMaxDelay)
                .atMost(retryMaxRetries))
                .onFailure().invoke(log::unableToSend));

    }

    private Uni<? extends Message<?>> send(JmsResourceHolder<JMSProducer> resourceHolder, Message<?> message) {
        Object payload = message.getPayload();

        // Check for shared transactional session context from incoming message
        JMSContext sharedContext = null;
        if (sessionSharingEnabled) {
            sharedContext = message.getMetadata(JmsSessionContext.class)
                    .map(JmsSessionContext::jmsContext)
                    .orElse(null);
        }

        JmsXaTransactionMetadata xaMeta = null;
        if (sharedContext != null) {
            xaMeta = message.getMetadata(JmsXaTransactionMetadata.class).orElse(null);
            if (message.getMetadata(JmsSessionContext.class).get().transactionMode() == JmsTransactionMode.XA
                    && xaMeta == null) {
                return Uni.createFrom().failure(new IllegalStateException(
                        "Message carries an XA JmsSessionContext but no JmsXaTransactionMetadata"));
            }
        }

        Destination destination;
        JMSContext context;
        JMSProducer producer;
        if (sharedContext != null) {
            log.usingSharedSessionContextForSending(destinationName);
            context = sharedContext;
            destination = getDestination(context, destinationName, destinationType);
            producer = context.createProducer();
        } else {
            destination = resourceHolder.getDestination();
            context = resourceHolder.getContext();
            producer = resourceHolder.getClient();
        }
        // If the payload is a JMS Message, send it as it is, ignoring metadata.
        if (payload instanceof jakarta.jms.Message) {
            configureProducer(producer, null);
            outgoingTrace(destination, message, (jakarta.jms.Message) payload);
            return dispatch(message, xaMeta, producer, destination, (jakarta.jms.Message) payload);
        }

        try {
            jakarta.jms.Message outgoing;
            if (payload instanceof String || payload.getClass().isPrimitive() || isPrimitiveBoxed(payload.getClass())) {
                outgoing = context.createTextMessage(payload.toString());
                outgoing.setStringProperty("_classname", payload.getClass().getName());
                outgoing.setJMSType(payload.getClass().getName());
            } else if (payload.getClass().isArray() && payload.getClass().getComponentType().equals(Byte.TYPE)) {
                BytesMessage o = context.createBytesMessage();
                o.writeBytes((byte[]) payload);
                outgoing = o;
            } else {
                outgoing = context.createTextMessage(jsonMapping.toJson(payload));
                outgoing.setJMSType(payload.getClass().getName());
                outgoing.setStringProperty("_classname", payload.getClass().getName());
            }

            OutgoingJmsMessageMetadata metadata = message.getMetadata(OutgoingJmsMessageMetadata.class).orElse(null);
            Destination actualDestination;
            if (metadata != null) {
                String correlationId = metadata.getCorrelationId();
                Destination replyTo = metadata.getReplyTo();
                Destination dest = metadata.getDestination();
                String type = metadata.getType();
                JmsProperties properties = metadata.getProperties();
                if (correlationId != null) {
                    outgoing.setJMSCorrelationID(correlationId);
                }
                if (replyTo != null) {
                    outgoing.setJMSReplyTo(replyTo);
                }
                if (dest != null) {
                    outgoing.setJMSDestination(dest);
                }
                if (type != null) {
                    outgoing.setJMSType(type);
                }
                if (properties != null) {
                    if (!(properties instanceof JmsPropertiesBuilder.OutgoingJmsProperties)) {
                        throw ex.illegalStateUnableToMapProperties(properties.getClass().getName());
                    }
                    JmsPropertiesBuilder.OutgoingJmsProperties op = ((JmsPropertiesBuilder.OutgoingJmsProperties) properties);
                    op.getProperties().forEach(p -> p.apply(outgoing));
                }
                actualDestination = dest != null ? dest : destination;
            } else {
                actualDestination = destination;
            }

            configureProducer(producer, metadata);
            outgoingTrace(actualDestination, message, outgoing);
            return dispatch(message, xaMeta, producer, actualDestination, outgoing);
        } catch (JMSException e) {
            return Uni.createFrom().failure(new IllegalStateException(e));
        }
    }

    /**
     * JMS {@code send()} overwrites these headers on the message with the producer's values, so they are set on the
     * producer. The producer is reused across messages, so every send sets all of them (metadata value or channel default).
     * This is safe only because sends are serialized (transformToUniAndConcatenate).
     */
    private void configureProducer(JMSProducer producer, OutgoingJmsMessageMetadata metadata) {
        int deliveryMode = metadata != null ? metadata.getDeliveryMode() : -1;
        int priority = metadata != null ? metadata.getPriority() : -1;
        long deliveryDelay = metadata != null ? metadata.getDeliveryDelay() : -1;
        long timeToLive = metadata != null ? metadata.getTimeToLive() : -1;
        producer.setDeliveryMode(deliveryMode != -1 ? deliveryMode : defaultDeliveryMode);
        producer.setPriority(priority != -1 ? priority : defaultPriority);
        producer.setDeliveryDelay(deliveryDelay != -1 ? deliveryDelay : defaultDeliveryDelay);
        producer.setTimeToLive(timeToLive != -1 ? timeToLive : defaultTimeToLive);
    }

    private void outgoingTrace(Destination actualDestination, Message<?> message, jakarta.jms.Message payload) {
        if (isTracingEnabled) {
            JmsTrace jmsTrace = new JmsTrace.Builder()
                    .withQueue(actualDestination.toString())
                    .withMessage(payload)
                    .build();
            jmsInstrumenter.traceOutgoing(message, jmsTrace);
        }
    }

    private boolean isPrimitiveBoxed(Class<?> c) {
        return c.equals(Boolean.class)
                || c.equals(Integer.class)
                || c.equals(Byte.class)
                || c.equals(Double.class)
                || c.equals(Float.class)
                || c.equals(Short.class)
                || c.equals(Character.class)
                || c.equals(Long.class);
    }

    private Uni<? extends Message<?>> dispatch(Message<?> incoming, JmsXaTransactionMetadata xaMeta,
            JMSProducer producer, Destination destination, jakarta.jms.Message outgoing) {
        return Uni.createFrom().item(incoming)
                .invoke(() -> {
                    if (xaMeta != null) {
                        try (var scope = xaMeta.withTransaction()) {
                            producer.send(destination, outgoing);
                        }
                    } else {
                        producer.send(destination, outgoing);
                    }
                })
                .call(message -> Uni.createFrom().completionStage(incoming::ack))
                .runSubscriptionOn(executor);
    }

    Flow.Subscriber<Message<?>> getSink() {
        return sink;
    }

}
