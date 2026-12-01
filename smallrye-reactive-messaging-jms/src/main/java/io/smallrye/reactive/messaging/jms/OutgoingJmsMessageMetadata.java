package io.smallrye.reactive.messaging.jms;

import jakarta.jms.DeliveryMode;
import jakarta.jms.Destination;

public class OutgoingJmsMessageMetadata implements JmsMessageMetadata {

    private final String correlationId;
    private final Destination replyTo;
    private final Destination destination;
    private final int deliveryMode;
    private final String type;
    private final int priority;
    private final long deliveryDelay;
    private final long timeToLive;
    private final JmsProperties properties;

    public OutgoingJmsMessageMetadata(String correlationId, Destination replyTo, Destination destination,
            int deliveryMode, String type, JmsProperties properties) {
        this(correlationId, replyTo, destination, deliveryMode, type, -1, -1, -1, properties);
    }

    public OutgoingJmsMessageMetadata(String correlationId, Destination replyTo, Destination destination,
            int deliveryMode, String type, int priority, long deliveryDelay, long timeToLive,
            JmsProperties properties) {
        if (deliveryMode != -1 && deliveryMode != DeliveryMode.PERSISTENT && deliveryMode != DeliveryMode.NON_PERSISTENT) {
            throw new IllegalArgumentException("Invalid delivery mode: " + deliveryMode);
        }
        if (priority < -1 || priority > 9) {
            throw new IllegalArgumentException("Invalid priority, must be between 0 and 9: " + priority);
        }
        if (deliveryDelay < -1) {
            throw new IllegalArgumentException("Invalid delivery delay: " + deliveryDelay);
        }
        if (timeToLive < -1) {
            throw new IllegalArgumentException("Invalid time to live: " + timeToLive);
        }
        this.correlationId = correlationId;
        this.replyTo = replyTo;
        this.destination = destination;
        this.deliveryMode = deliveryMode;
        this.type = type;
        this.priority = priority;
        this.deliveryDelay = deliveryDelay;
        this.timeToLive = timeToLive;
        this.properties = properties;
    }

    @Override
    public String getCorrelationId() {
        return correlationId;
    }

    @Override
    public Destination getReplyTo() {
        return replyTo;
    }

    @Override
    public Destination getDestination() {
        return destination;
    }

    @Override
    public int getDeliveryMode() {
        return deliveryMode;
    }

    @Override
    public String getType() {
        return type;
    }

    public int getPriority() {
        return priority;
    }

    public long getDeliveryDelay() {
        return deliveryDelay;
    }

    public long getTimeToLive() {
        return timeToLive;
    }

    @Override
    public JmsProperties getProperties() {
        return properties;
    }

    public static OutgoingJmsMessageMetadataBuilder builder() {
        return new OutgoingJmsMessageMetadataBuilder();
    }

    public static final class OutgoingJmsMessageMetadataBuilder {
        private String correlationId;
        private Destination replyTo;
        private Destination destination;
        private int deliveryMode = -1;
        private String type;
        private int priority = -1;
        private long deliveryDelay = -1;
        private long timeToLive = -1;
        private JmsProperties properties;

        public OutgoingJmsMessageMetadataBuilder withCorrelationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public OutgoingJmsMessageMetadataBuilder withReplyTo(Destination replyTo) {
            this.replyTo = replyTo;
            return this;
        }

        public OutgoingJmsMessageMetadataBuilder withDestination(Destination destination) {
            this.destination = destination;
            return this;
        }

        /**
         * @param deliveryMode {@link DeliveryMode#PERSISTENT} or {@link DeliveryMode#NON_PERSISTENT},
         *        {@code -1} to use the channel's {@code delivery-mode}
         */
        public OutgoingJmsMessageMetadataBuilder withDeliveryMode(int deliveryMode) {
            this.deliveryMode = deliveryMode;
            return this;
        }

        public OutgoingJmsMessageMetadataBuilder withType(String type) {
            this.type = type;
            return this;
        }

        /**
         * @param priority the JMS priority, from 0 to 9, {@code -1} to use the channel's {@code priority}
         */
        public OutgoingJmsMessageMetadataBuilder withPriority(int priority) {
            this.priority = priority;
            return this;
        }

        /**
         * @param deliveryDelay the delivery delay in milliseconds ({@code 0} means no delay),
         *        {@code -1} to use the channel's {@code delivery-delay}
         */
        public OutgoingJmsMessageMetadataBuilder withDeliveryDelay(long deliveryDelay) {
            this.deliveryDelay = deliveryDelay;
            return this;
        }

        /**
         * @param timeToLive the time to live in milliseconds ({@code 0} means the message never expires),
         *        {@code -1} to use the channel's {@code ttl}
         */
        public OutgoingJmsMessageMetadataBuilder withTimeToLive(long timeToLive) {
            this.timeToLive = timeToLive;
            return this;
        }

        public OutgoingJmsMessageMetadataBuilder withProperties(JmsProperties properties) {
            this.properties = properties;
            return this;
        }

        public OutgoingJmsMessageMetadata build() {
            return new OutgoingJmsMessageMetadata(correlationId, replyTo, destination, deliveryMode, type, priority,
                    deliveryDelay, timeToLive, properties);
        }
    }
}
