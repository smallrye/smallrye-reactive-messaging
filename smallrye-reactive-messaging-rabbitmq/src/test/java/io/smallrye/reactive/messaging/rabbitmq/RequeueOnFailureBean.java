package io.smallrye.reactive.messaging.rabbitmq;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.enterprise.context.ApplicationScoped;

import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.eclipse.microprofile.reactive.messaging.Message;

/**
 * A bean that nacks every delivery without metadata, so that the channel's
 * failure strategy decides how the message is settled.
 */
@ApplicationScoped
public class RequeueOnFailureBean {
    private final List<Integer> list = new CopyOnWriteArrayList<>();
    private final List<Integer> dlqList = new CopyOnWriteArrayList<>();

    @Incoming("data")
    public CompletionStage<Void> process(Message<String> input) {
        list.add(Integer.parseInt(input.getPayload()));
        return input.nack(new RuntimeException("always failing"));
    }

    @Incoming("data-dlq")
    public void dlq(String msg) {
        dlqList.add(Integer.parseInt(msg));
    }

    public List<Integer> getResults() {
        return list;
    }

    public List<Integer> getDlqResults() {
        return dlqList;
    }
}
