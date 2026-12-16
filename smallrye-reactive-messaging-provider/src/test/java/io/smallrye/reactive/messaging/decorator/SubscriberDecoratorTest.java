package io.smallrye.reactive.messaging.decorator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.enterprise.context.ApplicationScoped;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;
import org.eclipse.microprofile.reactive.messaging.Outgoing;
import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Multi;
import io.smallrye.reactive.messaging.SubscriberDecorator;
import io.smallrye.reactive.messaging.WeldTestBase;

/**
 * A {@link SubscriberDecorator} decorates the incoming channel of every method that consumes one,
 * including the methods that also produce to an outgoing channel.
 */
public class SubscriberDecoratorTest extends WeldTestBase {

    @Test
    void testSubscriberDecoratorOnProcessor() {
        addBeanClass(MarkingSubscriberDecorator.class, Producer.class, Processor.class, Sink.class);
        initialize();

        Sink sink = get(Sink.class);
        await().until(() -> sink.received().size() == 3);
        assertThat(sink.received()).containsExactly("A!", "B!", "C!");
        assertThat(get(MarkingSubscriberDecorator.class).channels()).contains("source", "processed");
    }

    @Test
    void testSubscriberDecoratorOnStreamTransformer() {
        addBeanClass(MarkingSubscriberDecorator.class, Producer.class, StreamTransformer.class, Sink.class);
        initialize();

        Sink sink = get(Sink.class);
        await().until(() -> sink.received().size() == 3);
        assertThat(sink.received()).containsExactly("A!", "B!", "C!");
        assertThat(get(MarkingSubscriberDecorator.class).channels()).contains("source", "processed");
    }

    /**
     * Records the channels it decorates, and appends "!" to the payloads consumed from "source".
     */
    @ApplicationScoped
    public static class MarkingSubscriberDecorator implements SubscriberDecorator {

        private final List<String> channels = new CopyOnWriteArrayList<>();

        @Override
        public Multi<? extends Message<?>> decorate(Multi<? extends Message<?>> toBeSubscribed, List<String> channelName,
                Config channelConfig) {
            channels.addAll(channelName);
            if (channelName.contains("source")) {
                return toBeSubscribed.map(m -> m.withPayload(m.getPayload() + "!"));
            }
            return toBeSubscribed;
        }

        public List<String> channels() {
            return channels;
        }
    }

    @ApplicationScoped
    public static class Producer {

        @Outgoing("source")
        public Multi<String> produce() {
            return Multi.createFrom().items("a", "b", "c");
        }
    }

    @ApplicationScoped
    public static class Processor {

        @Incoming("source")
        @Outgoing("processed")
        public String process(String payload) {
            return payload.toUpperCase();
        }
    }

    @ApplicationScoped
    public static class StreamTransformer {

        @Incoming("source")
        @Outgoing("processed")
        public Multi<String> transform(Multi<String> payloads) {
            return payloads.map(String::toUpperCase);
        }
    }

    @ApplicationScoped
    public static class Sink {

        private final List<String> received = new CopyOnWriteArrayList<>();

        @Incoming("processed")
        public void consume(String payload) {
            received.add(payload);
        }

        public List<String> received() {
            return received;
        }
    }
}
