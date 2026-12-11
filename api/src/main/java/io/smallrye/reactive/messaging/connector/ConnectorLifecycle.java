package io.smallrye.reactive.messaging.connector;

import io.smallrye.common.annotation.Experimental;
import io.smallrye.mutiny.Uni;

/**
 * Lifecycle hooks for connectors, called per-channel during close.
 * <p>
 * The per-channel hooks are called in two separate phases:
 * <ol>
 * <li><strong>Prepare-close phase</strong> — the framework drains in-flight messages (via pausable channel),
 * then calls {@link #prepareCloseIncoming(String)} / {@link #prepareCloseOutgoing(String)} for
 * connector-specific cleanup while the transport client is still alive
 * (e.g. flush commits, terminate failure handlers).</li>
 * <li><strong>Close phase</strong> (later, once the outgoing channels are drained) — calls
 * {@link #closeIncoming(String)} / {@link #closeOutgoing(String)} to close the transport client
 * and release resources.</li>
 * </ol>
 * <p>
 * After all channels have been closed, {@link #terminate()} is called once per connector
 * to clean up connector-wide resources (e.g. admin clients, caches, shared connections).
 * <p>
 * <strong>Idempotency:</strong> {@link #terminate()} is the final cleanup step. The per-channel hooks are
 * called first, and {@code terminate()} runs afterward to release whatever was not already closed per
 * channel (e.g. channels created after shutdown started, or channels whose close failed or timed out).
 * It must therefore be able to close any remaining channel on its own. Implementations should track
 * channels (e.g. in a {@code ConcurrentHashMap}) and remove them during per-channel close, so that
 * {@code terminate()} only cleans up channels that were not already closed individually.
 */
@Experimental("SmallRye only feature")
public interface ConnectorLifecycle {

    /**
     * Called after in-flight messages have been drained, while the transport client is still alive.
     * Use this to perform connector-specific cleanup such as flushing commits or completing handlers.
     *
     * @param channel the channel name
     * @return a {@link Uni} completed when prepare-close is done
     */
    default Uni<Void> prepareCloseIncoming(String channel) {
        return Uni.createFrom().voidItem();
    }

    /**
     * Called after in-flight messages have been drained, while the transport client is still alive.
     * Use this to perform connector-specific cleanup such as flushing pending sends.
     *
     * @param channel the channel name
     * @return a {@link Uni} completed when prepare-close is done
     */
    default Uni<Void> prepareCloseOutgoing(String channel) {
        return Uni.createFrom().voidItem();
    }

    /**
     * Called during the close phase to release per-channel resources.
     * Use this to close the transport client.
     *
     * @param channel the channel name
     * @return a {@link Uni} completed when the channel is closed
     */
    default Uni<Void> closeIncoming(String channel) {
        return Uni.createFrom().voidItem();
    }

    /**
     * Called during the close phase to release per-channel resources.
     * Use this to close the transport client.
     *
     * @param channel the channel name
     * @return a {@link Uni} completed when the channel is closed
     */
    default Uni<Void> closeOutgoing(String channel) {
        return Uni.createFrom().voidItem();
    }

    /**
     * Called once after all channels for this connector have been closed.
     * Use this to clean up connector-wide resources such as admin clients, caches, or shared connections.
     *
     * @return a {@link Uni} completed when connector-wide cleanup is done
     */
    default Uni<Void> terminate() {
        return Uni.createFrom().voidItem();
    }
}
