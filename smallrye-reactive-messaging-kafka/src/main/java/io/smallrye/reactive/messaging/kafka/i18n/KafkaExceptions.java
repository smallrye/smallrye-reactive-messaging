package io.smallrye.reactive.messaging.kafka.i18n;

import java.util.NoSuchElementException;

import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.UnsatisfiedResolutionException;

import org.jboss.logging.Messages;
import org.jboss.logging.annotations.Cause;
import org.jboss.logging.annotations.Message;
import org.jboss.logging.annotations.MessageBundle;

/**
 * Exceptions for Kafka Connector
 * Assigned ID range is 18000-18099
 */
@MessageBundle(projectCode = "SRMSG", length = 5)
public interface KafkaExceptions {

    KafkaExceptions ex = Messages.getBundle(KafkaExceptions.class);

    @Message(id = 18000, value = "`message` does not contain metadata of class %s")
    IllegalArgumentException illegalArgumentNoMetadata(Class c);

    @Message(id = 18001, value = "Unknown failure strategy: %s")
    IllegalArgumentException illegalArgumentUnknownFailureStrategy(String strategy);

    @Message(id = 18002, value = "Expecting downstream to consume without back-pressure")
    IllegalStateException illegalStateConsumeWithoutBackPressure();

    @Message(id = 18003, value = "Only one subscriber allowed")
    IllegalStateException illegalStateOnlyOneSubscriber();

    @Message(id = 18004, value = "Invalid failure strategy: %s")
    IllegalArgumentException illegalArgumentInvalidFailureStrategy(String strategy);

    @Message(id = 18005, value = "Unknown commit strategy: %s")
    IllegalArgumentException illegalArgumentUnknownCommitStrategy(String strategy);

    @Message(id = 18006, value = "Invalid commit strategy: %s")
    IllegalArgumentException illegalArgumentInvalidCommitStrategy(String strategy);

    @Message(id = 18007, value = "Unable to find the KafkaConsumerRebalanceListener named `%s` for channel `%s`")
    UnsatisfiedResolutionException unableToFindRebalanceListener(String name, String channel);

    @Message(id = 18008, value = "Unable to select the KafkaConsumerRebalanceListener named `%s` for channel `%s` - too many matches (%d)")
    AmbiguousResolutionException unableToFindRebalanceListener(String name, String channel, int count);

    @Message(id = 18009, value = "Cannot configure the Kafka consumer for channel `%s` - the `mp.messaging.incoming.%s.value.deserializer` property is missing")
    IllegalArgumentException missingValueDeserializer(String channel, String channelAgain);

    @Message(id = 18010, value = "Unable to create an instance of `%s`")
    IllegalArgumentException unableToCreateInstance(String clazz, @Cause Throwable cause);

    @Message(id = 18011, value = "Unable to find the DeserializationFailureHandler named `%s` for channel `%s`")
    UnsatisfiedResolutionException unableToFindDeserializationFailureHandler(String name, String channel);

    @Message(id = 18012, value = "Unable to select the DeserializationFailureHandler named `%s` for channel `%s` - too many matches (%d)")
    AmbiguousResolutionException unableToFindDeserializationFailureHandler(String name, String channel, int count);

    @Message(id = 18013, value = "Cannot configure the Kafka producer for channel `%s` - the `mp.messaging.outgoing.%s.value.serializer` property is missing")
    IllegalArgumentException missingValueSerializer(String channel, String channelAgain);

    @Message(id = 18014, value = "The config property '%s' is required but it could not be found in any config source")
    NoSuchElementException missingProperty(String propertyName);

    @Message(id = 18015, value = "Cannot convert property '%s' of type %s to %s")
    NoSuchElementException cannotConvertProperty(String propertyName, Class<?> type, Class<?> targetType);

    @Message(id = 18016, value = "Unable to find the SerializationFailureHandler named `%s` for channel `%s`")
    UnsatisfiedResolutionException unableToFindSerializationFailureHandler(String name, String channel);

    @Message(id = 18017, value = "Unable to select the SerializationFailureHandler named `%s` for channel `%s` - too many matches (%d)")
    AmbiguousResolutionException unableToFindSerializationFailureHandler(String name, String channel, int count);

    @Message(id = 18018, value = "Unable to find the Kafka consumer for channel `%s`")
    IllegalStateException unableToFindConsumerForChannel(String channel);

    @Message(id = 18019, value = "Unable to find Kafka metadata in message `%s`")
    IllegalArgumentException noKafkaMetadataFound(org.eclipse.microprofile.reactive.messaging.Message<?> message);

    @Message(id = 18020, value = "A transaction is already in progress for channel `%s`")
    IllegalStateException transactionInProgress(String channel);

    @Message(id = 18021, value = "Exactly-once processing is not supported on channels with multiple partitions `%s`")
    IllegalStateException exactlyOnceProcessingNotSupported(String channel);

    @Message(id = 18022, value = "The Kafka incoming configuration for channel `%s` cannot use `topics` and `%s` at the same time")
    IllegalArgumentException invalidTopics(String channel, String configKey);

    @Message(id = 18023, value = "Invalid Kafka incoming configuration for channel `%s`, `assign-seek` portion `%s` is invalid. It must respect the format `<topic>:|<partition>|:<offset>`.")
    IllegalArgumentException invalidAssignSeek(String channel, String assignSeek, @Cause Throwable throwable);

    @Message(id = 18024, value = "Invalid Kafka incoming configuration for channel `%s`, `assign-seek` portion `%s` is invalid. If topic portion is not present, a single `topic` configuration is needed.")
    IllegalArgumentException invalidAssignSeekTopic(String channel, String assignSeek);

    @Message(id = 18025, value = "Partition rebalance during exactly-once processing for channel `%s`: current consumer group metadata: %s, generation id for message: %s")
    IllegalStateException exactlyOnceProcessingRebalance(String channel, String groupMetadata, String generationId);

    @Message(id = 18026, value = "Pooled producer does not support `%s`. Use transactionScope().")
    UnsupportedOperationException pooledProducerUnsupportedOperation(String operation);

    @Message(id = 18027, value = "Pooled producer pool exhausted (max-pool-size=%d) on channel `%s`. Increase pooled-producer.max-pool-size or reduce concurrent transaction scopes.")
    IllegalStateException pooledProducerPoolExhausted(int maxPoolSize, String channel);

    @Message(id = 18028, value = "Pooled producer is closed")
    IllegalStateException pooledProducerClosed();

    @Message(id = 18029, value = "Transaction not started. Call beginTransaction() first.")
    IllegalStateException transactionNotStarted();

    @Message(id = 18030, value = "`delayed-retry-topic.topics` for Kafka channel `%s` must contain at least one topic and no blank topics")
    IllegalArgumentException emptyDelayedRetryTopics(String channel);

    @Message(id = 18031, value = "`delayed-retry-topic.delays` for Kafka channel `%s` requires one delay per retry topic (expected %d, got %d)")
    IllegalArgumentException wrongDelayedRetryDelayCount(String channel, int expected, int actual);

    @Message(id = 18032, value = "Invalid `delayed-retry-topic.topics` entry `%s` for Kafka channel `%s`: use a `_<milliseconds>` suffix or set `delayed-retry-topic.delays`")
    IllegalArgumentException invalidDelayedRetryTopic(String topic, String channel, @Cause Throwable cause);

    @Message(id = 18033, value = "Invalid `delayed-retry-topic.delays` value `%s` for topic `%s` on Kafka channel `%s`: expected a non-negative integer in milliseconds")
    IllegalArgumentException invalidDelayedRetryDelay(String value, String topic, String channel, @Cause Throwable cause);

    @Message(id = 18034, value = "`delayed-retry-topic.delays` for Kafka channel `%s` assigns different delays to retry topic `%s`")
    IllegalArgumentException conflictingDelayedRetryDelays(String channel, String topic);

}
