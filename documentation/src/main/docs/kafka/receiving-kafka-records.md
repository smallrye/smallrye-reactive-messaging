# Receiving Kafka Records

The Kafka Connector retrieves Kafka Records from Kafka Brokers and maps
each of them to Reactive Messaging `Messages`.

## Example

Let’s imagine you have a Kafka broker running, and accessible using the
`kafka:9092` address (by default it would use `localhost:9092`).
Configure your application to receive Kafka records from a Kafka *topic*
on the `prices` channel as follows:

```properties
kafka.bootstrap.servers=kafka:9092 # <1>

mp.messaging.incoming.prices.connector=smallrye-kafka # <2>
mp.messaging.incoming.prices.value.deserializer=org.apache.kafka.common.serialization.DoubleDeserializer # <3>
mp.messaging.incoming.prices.broadcast=true # <4>
```

1.  Configure the broker location. You can configure it globally or per
    channel

2.  Configure the connector to manage the `prices` channel

3.  Sets the (Kafka) deserializer to read the record’s value

4.  Make sure that we can receive from more than one consumer (see
    `KafkaPriceConsumer` and `KafkaPriceMessageConsumer` below)

!!!note
    You don’t need to set the Kafka topic. By default, it uses the channel
    name (`prices`). You can configure the `topic` attribute to override it.

Then, your application receives `Message<Double>`. You can consume the
payload directly:

``` java
{{ insert('kafka/inbound/KafkaPriceConsumer.java') }}
```

Or, you can retrieve the `Message<Double>`:

``` java
{{ insert('kafka/inbound/KafkaPriceMessageConsumer.java') }}
```

## Deserialization

The deserialization is handled by the underlying Kafka Client. You need
to configure the:

-   `mp.messaging.incoming.[channel-name].value.deserializer` to
    configure the value deserializer (mandatory)

-   `mp.messaging.incoming.[channel-name].key.deserializer` to configure
    the key deserializer (optional, default to `String`)

If you want to use a custom deserializer, add it to your `CLASSPATH` and
configure the associate attribute.

In addition, the Kafka Connector also provides a set of *message
converters*. So you can receive *payloads* representing records from
Kafka using:

-   {{ javadoc('io.smallrye.reactive.messaging.kafka.Record', False, 'io.smallrye.reactive/smallrye-reactive-messaging-kafka') }} - a pair key/value
-   [ConsumerRecord<K,V>](https://kafka.apache.org/26/javadoc/index.html?org/apache/kafka/clients/consumer/ConsumerRecord.html) -
    a structure representing the record with all its metadata

``` java
{{ insert('kafka/inbound/Converters.java', 'code') }}
```

## Inbound Metadata

Messages coming from Kafka contains an instance of
{{ javadoc('io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata', False, 'io.smallrye.reactive/smallrye-reactive-messaging-kafka') }}
in the metadata. It provides the key, topic, partitions,
headers and so on:

``` java
{{ insert('kafka/inbound/KafkaMetadataExample.java', 'code') }}
```

## Acknowledgement

When a message produced from a Kafka record is acknowledged, the
connector invokes a *commit strategy*. These strategies decide when the
consumer offset for a specific topic/partition is committed. Committing
an offset indicates that all previous records have been processed. It is
also the position where the application would restart the processing
after a crash recovery or a restart.

Committing every offset has performance penalties as Kafka offset
management can be slow. However, not committing the offset often enough
may lead to message duplication if the application crashes between two
commits.

The Kafka connector supports three strategies:

-   `throttled` keeps track of received messages and commit to the next
    offset after the latest *acked* message in sequence. This strategy
    guarantees *at-least-once delivery* even if the channel performs
    asynchronous processing. The connector tracks the received records
    and periodically (period specified by `auto.commit.interval.ms`
    (default: 5000)) commits the highest consecutive offset. The
    connector will be marked as unhealthy if a message associated with a
    record is not acknowledged in
    `throttled.unprocessed-record-max-age.ms` (default: 120000). Indeed,
    this strategy cannot commit the offset as soon as a single record
    processing fails (see failure-strategy to configure what happens on
    failing processing). When a record exceeds this age, the connector
    reports a fatal failure: it closes the Kafka consumer, so the channel
    stops consuming, and the liveness check reports the record. The
    `failure-strategy` does not apply, as the record has not been nacked.
    Set this value above the longest processing time of a record,
    including the timeouts of any calls it makes. When processing
    involves sending to an outgoing Kafka channel, this value must be
    greater than the producer's `delivery.timeout.ms` (default:
    120000ms), otherwise the producer may still be retrying a send when
    the throttled commit handler considers the record as unprocessed for
    too long, breaking the ack chain. If
    `throttled.unprocessed-record-max-age.ms` is set to less than or
    equal to 0, it does not perform any health check verification. Such
    a setting might lead to running out of memory if there are poison
    pill messages. This strategy is the default if `enable.auto.commit`
    is not explicitly set to `true`.

    The `throttled` strategy supports concurrent processing with ordering
    guarantees using the `throttled.ordered` configuration. See
    [Concurrent Processing with Ordering Guarantees](#concurrent-processing-with-ordering-guarantees)
    for more details.

-   `checkpoint` allows persisting consumer offsets on a "state store",
    instead of committing them back to the Kafka broker. Using the
    `CheckpointMetadata` API, consumer code can persist a processing
    state with the offset to mark the progress of a consumer.
    When the processing continues from a previously persisted offset,
    it seeks the Kafka consumer to that offset and also restores the
    persisted state, continuing the stateful processing from where it
    left off. The `checkpoint` strategy holds locally the processing
    state associated with the latest offset, and persists it
    periodically to the state store (period specified by
    `auto.commit.interval.ms` (default: 5000)). The connector will be
    marked as unhealthy if no processing state is persisted to the state
    store in `checkpoint.unsynced-state-max-age.ms` (default: 10000).
    Using the `CheckpointMetadata` API the user code can force to persist
    the state on message ack. If `checkpoint.unsynced-state-max-age.ms`
    is set to less than or equal to 0, it does not perform any health
    check verification. For more information, see
    [Stateful processing with Checkpointing](#stateful-processing-with-checkpointing)

-   `latest` commits the record offset received by the Kafka consumer as
    soon as the associated message is acknowledged (if the offset is
    higher than the previously committed offset). This strategy provides
    *at-least-once* delivery if the channel processes the message
    without performing any asynchronous processing. This strategy should
    not be used on high-load as offset commit is expensive. However, it
    reduces the risk of duplicates.

-   `ignore` performs no commit. This strategy is the default strategy
    when the consumer is explicitly configured with `enable.auto.commit`
    to `true`. It delegates the offset commit to the Kafka client. When
    `enable.auto.commit` is `true` this strategy **DOES NOT** guarantee
    at-least-once delivery. However, if the processing failed between
    two commits, messages received after the commit and before the
    failure will be re-processed.

!!!important
    The Kafka connector disables the Kafka *auto commit* if not explicitly
    enabled. This behavior differs from the traditional Kafka consumer.

If high-throughout is important for you, and not limited by the
downstream, we recommend to either:

-   Use the `throttled` policy
-   or set `enable.auto.commit` to `true` and annotate the consuming
    method with `@Acknowledgment(Acknowledgment.Strategy.NONE)`

## Backpressure with Pause/Resume

The Kafka connector automatically applies backpressure using the
`pause-if-no-requests` mechanism (default: `true`).
The connector buffers records fetched from Kafka and *pauses* the
consumer when the buffer is full
(`max.poll.records * max-queue-size-factor`, default: 1000),
then *resumes* when it drains to `max.poll.records` (default: 500).

When paused, the connector does not stop polling the Kafka consumer.
Instead, it polls with a zero timeout so that no records are retrieved,
but the consumer continues to send heartbeats to the broker.
This prevents the consumer from being considered dead and kicked out
of the consumer group.

For manual per-partition pause and resume, see the
[KafkaClientService](client-service.md#manual-partition-pauseresume)
section.

## Concurrent Processing with Ordering Guarantees

!!!warning "Experimental"
    Ordered concurrent processing is experimental, and APIs and features are subject to change.

When processing Kafka messages concurrently (using `@Blocking(ordered = false)`),
you can configure ordering guarantees using the `ordered` attribute.

### Choosing a Commit Strategy

- **`ordered=key`**: Messages from the same partition but with different keys can be acknowledged
  out of order. Use `commit-strategy=throttled`, which tracks out-of-order acknowledgements and
  commits offsets correctly.

- **`ordered=partition`**: Messages within a partition are processed sequentially, so
  acknowledgements are always in order. This works with any commit strategy, including
  `commit-strategy=ignore` for exactly-once transactional processing.

### Processing Order Modes

- **`unordered`** (default): Messages are processed without any ordering guarantees,
  allowing maximum concurrency across all partitions and keys.

- **`key`**: Messages with the same key from the same topic-partition are
  processed sequentially, while messages with different keys or from different
  partitions can be processed concurrently. This ensures per-key ordering within
  each partition.

- **`partition`**: Messages from the same topic-partition are processed
  sequentially, but messages from different partitions can be processed concurrently.
  This ensures partition-level ordering while still allowing parallelism across
  partitions.

### Examples

Configure the `ordered` property and use the `@Blocking(ordered = false)` annotation
to enable concurrent processing with ordering guarantees:

```properties
mp.messaging.incoming.orders.connector=smallrye-kafka
mp.messaging.incoming.orders.topic=orders
mp.messaging.incoming.orders.commit-strategy=throttled
mp.messaging.incoming.orders.ordered=key

# Configure worker pool concurrency for thread pool size
smallrye.messaging.worker.order-pool.max-concurrency=10

# Configure merge concurrency (how many groups can process concurrently)
# Should typically match or be less than worker pool max-concurrency
mp.messaging.incoming.orders.ordered.max-concurrency=10
```

```java
@Incoming("orders")
@Blocking(ordered = false, value = "order-pool")
public void processOrder(Order order) {
    // Orders with the same key are processed sequentially
    // Orders with different keys can be processed concurrently
}
```

For exactly-once transactional processing, use `ordered=partition` with `commit-strategy=ignore`
to avoid dual offset commits:

```properties
mp.messaging.incoming.data.connector=smallrye-kafka
mp.messaging.incoming.data.topic=data
mp.messaging.incoming.data.commit-strategy=ignore
mp.messaging.incoming.data.ordered=partition
```

In order to allow creating more groups (of keys or partitions) that can be processed concurrently,
each group buffers ordered messages to process.
The `max-queue-size-factor` (default: 2) attribute controls the buffer size per group, calculated as
`max.poll.records * max-queue-size-factor`.
The `ordered.max-concurrency` attribute controls how many groups can be processed concurrently.
If not set, it defaults to `max.poll.records`.
When buffers of all groups are full, backpressure is applied to pause consumption.

!!!note "Deprecation"
    The `throttled.ordered` and `throttled.ordered.max-concurrency` attributes are deprecated.
    Use `ordered` and `ordered.max-concurrency` instead, which work with any commit strategy.

## Failure Management

If a message produced from a Kafka record is *nacked*, a failure
strategy is applied. The Kafka connector supports 3 strategies:

-   `fail` - fail the application, no more records will be processed.
    (default) The offset of the record that has not been processed
    correctly is not committed.

-   `ignore` - the failure is logged, but the processing continue. The
    offset of the record that has not been processed correctly is
    committed.

-   `dead-letter-queue` - the offset of the record that has not been
    processed correctly is committed, but the record is written to a
    (Kafka) *dead letter queue* topic.

-   `delayed-retry-topic` - the offset of the record that has not been
    processed correctly is still committed, but the record is written to
    a series of Kafka topics for retrying the processing with some delay.
    This allows retrying failed records by reconsuming them later without
    blocking the processing of the latest records.

The strategy is selected using the `failure-strategy` attribute.

### Dead Letter Queue

In the case of `dead-letter-queue`, you can configure the following
attributes:

- `dead-letter-queue.topic`: the topic to use to write the records not
    processed correctly, default is `dead-letter-topic-$channel`, with
    `$channel` being the name of the channel.
- `dead-letter-queue.producer-client-id`: the client id used by the kafka
producer when sending records to dead letter queue topic. If not specified
it will default to `kafka-dead-letter-topic-producer-$client-id`, with $client-id
being the value obtained from consumer client id.


- `dead-letter-queue.key.serializer`: the serializer used to write the
    record key on the dead letter queue. By default, it deduces the
    serializer from the key deserializer.

- `dead-letter-queue.value.serializer`: the serializer used to write
    the record value on the dead letter queue. By default, it deduces
    the serializer from the value deserializer.


The record written on the dead letter topic contains the original
record’s headers, as well as a set of additional headers about the
original record:

-   `dead-letter-reason` - the reason of the failure (the `Throwable`
    passed to `nack()`)

-   `dead-letter-cause` - the cause of the failure (the `getCause()` of
    the `Throwable` passed to `nack()`), if any

-   `dead-letter-topic` - the original topic of the record

-   `dead-letter-partition` - the original partition of the record
    (integer mapped to String)

-   `dead-letter-offset` - the original offset of the record (long
    mapped to String)

When using `dead-letter-queue`, it is also possible to change some
metadata of the record that is sent to the dead letter topic. To do
that, use the `Message.nack(Throwable, Metadata)` method:

``` java
{{ insert('kafka/inbound/KafkaDeadLetterExample.java', 'code') }}
```

The `Metadata` may contain an instance of `OutgoingKafkaRecordMetadata`.
If the instance is present, the following properties will be used:

-   key; if not present, the original record’s key will be used

-   topic; if not present, the configured dead letter topic will be used

-   partition; if not present, partition will be assigned automatically

-   headers; combined with the original record’s headers, as well as the
    `dead-letter-*` headers described above

### Delayed Retry Topic

!!!Experimental
    Delayed retry topic feature is experimental.

The delayed retry topic strategy allows failed records to be automatically retried by forwarding them to a series of retry topics.
Each retry topic is associated with a specific delay time, which is expressed in milliseconds.
When a record processing fails, it is forwarded to the first retry topic.
The failure strategy then consumes these records and dispatches them to be retried again once the delay time of the topic has elapsed.

If the processing of a record fails again, the message is forwarded to the next topic in the list, with possibly a longer delay time.
If the processing of a record keeps failing, it will eventually be abandoned.
Alternatively, if the `dead-letter-queue.topic` property is configured, the record will be sent to the dead letter queue.

The Kafka producer client used when forwarding records to retry topics can be configured using the *dead-letter-queue* properties
namely, `dead-letter-queue.producer-client-id`, `dead-letter-queue.key.serializer` and `dead-letter-queue.value.serializer`.

Delayed retry topics and delays can be configured with following attributes:

- `delayed-retry-topic.topics` :
The comma-separated list of retry topics. Without `delayed-retry-topic.delays`, each topic name must end in `_[DELAY_IN_MILLISECONDS]`.
For example, `my_retry_topic_2000,my_retry_topic_4000,my_retry_topic_10000` will use three topics
*my_retry_topic_2000*, *my_retry_topic_4000* and *my_retry_topic_10000*, with 2000ms 4000ms and 10000ms respectively.

    If not configured, the source channel name is used. For a channel named `source`, the retry topics are
    `source_retry_10000`, `source_retry_20000` and `source_retry_50000`, with delays of 10, 20 and 50 seconds by default.

- `delayed-retry-topic.delays` :
An optional comma-separated list of non-negative integer delays in milliseconds, one per retry topic in the same order.
The values override any suffix in the topic names. If `delayed-retry-topic.topics` is omitted, specify three delays;
the generated topic names do not change. If a topic is listed more than once, use the same delay for each occurrence.
For example:

    ```properties
    mp.messaging.incoming.orders.failure-strategy=delayed-retry-topic
    mp.messaging.incoming.orders.delayed-retry-topic.topics=orders-retry-1,orders-retry-2
    mp.messaging.incoming.orders.delayed-retry-topic.delays=10000,20000
    ```

    The connector validates the retry delays at startup, whether they come from this property or from topic names.

- `delayed-retry-topic.max-retries` :
The maximum number of retries before abandoning the retries.
If configured higher than the number of retry topics the last topic is used until maximum number of retries is reached.
This can be configured to use a single retry topic with a fixed delay and multiple retries.

    For example, `delayed-retry-topic.topics=source_retry_10000` and `delayed-retry-topic.max-retries=4` will forward failed records
    to the topic *source_retry_10000* with maximum of 4 retries.

- `delayed-retry-topic.timeout` :
The global timeout in milliseconds for a retried record.
The timeout is calculated from the first failure for a record.
If the next retry will reach the timeout, instead of forwarding to the retry topic the retry is abandoned and,
if configured, the record is forwarded to the dead letter queue.

    The default is 120 seconds.

!!!Important
    While you can use [Smallrye Fault Tolerance to retry processing](#retrying-processing),
    it will block the processing of further messages until the retried record is processed successfully, or abandoned.

    Delayed retry topic failure strategy allows effectively implementing non-blocking retries.
    But it will not preserve the order of messages inside a topic-partition.

The record written on the delayed retry topics will preserve the key and partition of the original record.
It also contains the original record’s headers, as well as a set of additional headers about the original record:

- `delayed-retry-count` the current number of retries
- `delayed-retry-original-timestamp` the original timestamp of the record
- `delayed-retry-first-processing-timestamp` the first processing timestamp of the record
- `delayed-retry-reason` the reason of the failure (the `Throwable` passed to `nack()`)
- `delayed-retry-cause` the cause of the failure (the `getCause()` of the `Throwable` passed to `nack()`), if any
- `delayed-retry-topic` the original topic of the record
- `delayed-retry-partition` the original partition of the record
- `delayed-retry-offset` the original offset of the record
- `delayed-retry-exception-class-name` the class name of the throwable passed to `nack()`
- `delayed-retry-cause-class-name` the class name of the the `getCause()` of the `Throwable` passed to `nack()`, if any

As for the dead letter queue it is possible to change forwarded values by providing a `OutgoingKafkaRecordMetadata`
when the message is nacked using `Message.nack(Throwable, Metadata)`.

!!! Note "Multiple partitions"
    The delayed retry topic strategy does not create retry topics automatically.
    If the source topic has multiple partitions, delayed retry and dead letter queue topics would need to be setup with the same number of partitions.

    It is possible to scale consumer application instances according to the number of partitions.
    But it is not guaranteed that the retry topics consumer will be assigned the same partition(s) as the main topic consumer.
    Therefore, retry processing of a record can happen in an other instance.

## Custom commit and failure strategies

In addition to provided strategies, it is possible to implement custom
commit and failure strategies and configure Kafka channels with them.

For example, for a custom commit strategy, implement the
{{ javadoc('io.smallrye.reactive.messaging.kafka.commit.KafkaCommitHandler', False, 'io.smallrye.reactive/smallrye-reactive-messaging-kafka') }} interface,
and provide a managed bean implementing the `KafkaCommitHandler.Factory` interface,
identified using `@Identifier` qualifier.

``` java
{{ insert('kafka/inbound/KafkaCustomCommit.java') }}
```

Finally, to use the custom commit strategy,
set the `commit-strategy` attribute to the identifier of the commit handler factory:
`mp.messaging.incoming.$channel.commit-strategy=custom`.
Similarly, custom failure strategies can be configured using `failure-strategy` attribute.

!!!note
    If the custom strategy implementation inherits
    {{ javadoc('io.smallrye.reactive.messaging.kafka.commit.ContextHolder', False, 'io.smallrye.reactive/smallrye-reactive-messaging-kafka') }} class it can access the
    Vert.x event-loop context created for the Kafka consumer


## Retrying processing

You can combine Reactive Messaging with [SmallRye Fault
Tolerance](https://github.com/smallrye/smallrye-fault-tolerance), and
retry processing when it fails:

``` java
@Incoming("kafka")
@Outgoing("processed")
@Retry(delay = 10, maxRetries = 5)
public String process(String v) {
   // ... retry if this method throws an exception
}
```

You can configure the delay, the number of retries, the jitter...

If your method returns a `Uni`, you need to add the `@NonBlocking`
annotation:

``` java
@Incoming("kafka")
@Outgoing("processed")
@Retry(delay = 10, maxRetries = 5)
@NonBlocking
public Uni<String> process(String v) {
   // ... retry if this method throws an exception or the returned Uni produce a failure
}
```

The incoming messages are acknowledged only once the processing
completes successfully. So, it commits the offset after the successful
processing. If after the retries the processing still failed, the
message is *nacked* and the failure strategy is applied.

You can also use `@Retry` on methods only consuming incoming messages:

``` java
@Incoming("kafka")
@Retry(delay = 10, maxRetries = 5)
public void consume(String v) {
   // ... retry if this method throws an exception
}
```

## Handling deserialization failures

Because deserialization happens before creating a `Message`, the failure
strategy presented above cannot be applied. However, when a
deserialization failure occurs, you can intercept it and provide a
fallback value. To achieve this, create a CDI bean implementing the
{{ javadoc('io.smallrye.reactive.messaging.kafka.api.DeserializationFailureHandler', False, 'io.smallrye.reactive/smallrye-reactive-messaging-kafka') }}
interface:

``` java
@ApplicationScoped
@Identifier("failure-retry") // Set the name of the failure handler
public class MyDeserializationFailureHandler
    implements DeserializationFailureHandler<JsonObject> { // Specify the expected type

    @Override
    public JsonObject decorateDeserialization(Uni<JsonObject> deserialization,
            String topic, boolean isKey, String deserializer, byte[] data,
            Headers headers) {
        return deserialization
                    .onFailure().retry().atMost(3)
                    .await().atMost(Duration.ofMillis(200));
    }
}
```

The bean must be exposed with the `@Identifier` qualifier specifying the
name of the bean. Then, in the connector configuration, specify the
following attribute:

-   `mp.messaging.incoming.$channel.key-deserialization-failure-handler`:
    name of the bean handling deserialization failures happening for the
    record’s key

-   `mp.messaging.incoming.$channel.value-deserialization-failure-handler`:
    name of the bean handling deserialization failures happening for the
    record’s value,

The handler is called with the deserialization action as a `Uni<T>`, the
record’s topic, a boolean indicating whether the failure happened on a
key, the class name of the deserializer that throws the exception, the
corrupted data, the exception, and the records headers augmented with
headers describing the failure (which ease the write to a dead letter).
On the deserialization `Uni` failure strategies like retry, providing a
fallback value or applying timeout can be implemented. Note that the
method must await on the result and return the deserialized object.
Alternatively, the handler can only implement
`handleDeserializationFailure` method and provide a fallback value,
which may be `null`.

If you don’t configure a deserialization failure handlers and a
deserialization failure happens, the application is marked unhealthy.
You can also ignore the failure, which will log the exception and
produce a `null` value. To enable this behavior, set the
`mp.messaging.incoming.$channel.fail-on-deserialization-failure`
attribute to `false`.

If the `fail-on-deserialization-failure` attribute is set to `false` and
the `failure-strategy` attribute is `dead-letter-queue` the failed record
will be sent to the corresponding *dead letter queue* topic.
The forwarded record will have the original key and value,
and the following headers set:

- `deserialization-failure-reason`: The deserialization failure message
- `deserialization-failure-cause`: The deserialization failure cause if any
- `deserialization-failure-key`: Whether the deserialization failure happened on a key
- `deserialization-failure-topic`: The topic of the incoming message when a deserialization failure happen
- `deserialization-failure-deserializer`: The class name of the underlying deserializer
- `deserialization-failure-key-data`: If applicable the key data that was not able to be deserialized
- `deserialization-failure-value-data`: If applicable the value data that was not able to be deserialized

## Receiving Cloud Events

The Kafka connector supports [Cloud Events](https://cloudevents.io/).
When the connector detects a *structured* or *binary* Cloud Events, it
adds a {{ javadoc('io.smallrye.reactive.messaging.kafka.IncomingKafkaCloudEventMetadata', False, 'io.smallrye.reactive/smallrye-reactive-messaging-kafka') }} in the metadata of the
Message. `IncomingKafkaCloudEventMetadata` contains the various (mandatory and optional) Cloud Event attributes.

If the connector cannot extract the Cloud Event metadata, it sends the
Message without the metadata.

### Binary Cloud Events

For `binary` Cloud Events, **all** mandatory Cloud Event attributes must
be set in the record header, prefixed by `ce_` (as mandated by the
[protocol
binding](https://github.com/cloudevents/spec/blob/v1.0/kafka-protocol-binding.md)).
The connector considers headers starting with the `ce_` prefix but not
listed in the specification as extensions. You can access them using the
`getExtension` method from `IncomingKafkaCloudEventMetadata`. You can
retrieve them as `String`.

The `datacontenttype` attribute is mapped to the `content-type` header
of the record. The `partitionkey` attribute is mapped to the record’s
key, if any.

Note that all headers are read as UTF-8.

With binary Cloud Events, the record’s key and value can use any
deserializer.

### Structured Cloud Events

For `structured` Cloud Events, the event is encoded in the record’s
value. Only JSON is supported, so your event must be encoded as JSON in
the record’s value.

Structured Cloud Event must set the `content-type` header of the record
to `application/cloudevents` or prefix the value with
`application/cloudevents` such as:
`application/cloudevents+json; charset=UTF-8`.

To receive structured Cloud Events, your value deserializer must be:

-   `org.apache.kafka.common.serialization.StringDeserializer`

-   `org.apache.kafka.common.serialization.ByteArrayDeserializer`

-   `io.vertx.kafka.client.serialization.JsonObjectDeserializer`

As mentioned previously, the value must be a valid JSON object
containing at least all the mandatory Cloud Events attributes.

If the record is a structured Cloud Event, the created Message’s payload
is the Cloud Event `data`.

The `partitionkey` attribute is mapped to the record’s key if any.

## Consumer Rebalance Listener

To handle offset commit and assigned partitions yourself, you can
provide a consumer rebalance listener. To achieve this, implement the
`io.smallrye.reactive.messaging.kafka.KafkaConsumerRebalanceListener`
interface, make the implementing class a bean, and add the `@Identifier`
qualifier. A usual use case is to store offset in a separate data store
to implement exactly-once semantic, or starting the processing at a
specific offset.

The listener is invoked every time the consumer topic/partition
assignment changes. For example, when the application starts, it invokes
the `partitionsAssigned` callback with the initial set of
topics/partitions associated with the consumer. If, later, this set
changes, it calls the `partitionsRevoked` and `partitionsAssigned`
callbacks again, so you can implement custom logic.

Note that the rebalance listener methods are called from the Kafka
*polling* thread and must block the caller thread until completion.
That’s because the rebalance protocol has synchronization barriers, and
using asynchronous code in a rebalance listener may be executed after
the synchronization barrier.

When topics/partitions are assigned or revoked from a consumer, it
pauses the message delivery and restarts once the rebalance completes.

If the rebalance listener handles offset commit on behalf of the user
(using the `ignore` commit strategy), the rebalance listener **must**
commit the offset synchronously in the `partitionsRevoked` callback. We
also recommend applying the same logic when the application stops.

Unlike the `ConsumerRebalanceListener` from Apache Kafka, the
`io.smallrye.reactive.messaging.kafka.KafkaConsumerRebalanceListener`
methods pass the Kafka `Consumer` and the set of topics/partitions.

### Example

In this example we set-up a consumer that always starts on messages from
at most 10 minutes ago (or offset 0). First we need to provide a bean
that implements the
`io.smallrye.reactive.messaging.kafka.KafkaConsumerRebalanceListener`
interface and is annotated with `@Identifier`. We then must configure
our inbound connector to use this named bean.

``` java
{{ insert('kafka/inbound/KafkaRebalancedConsumerRebalanceListener.java') }}
```

``` java
{{ insert('kafka/inbound/KafkaRebalancedConsumer.java') }}
```

To configure the inbound connector to use the provided listener we
either set the consumer rebalance listener’s name:

-   `mp.messaging.incoming.rebalanced-example.consumer-rebalance-listener.name=rebalanced-example.rebalancer`

Or have the listener’s name be the same as the group id:

-   `mp.messaging.incoming.rebalanced-example.group.id=rebalanced-example.rebalancer`

Setting the consumer rebalance listener’s name takes precedence over
using the group id.

## Receiving Kafka Records in Batches

By default, incoming methods receive each Kafka record individually.
Under the hood, Kafka consumer clients poll the broker constantly and
receive records in batches, presented inside the `ConsumerRecords`
container.

In **batch** mode, your application can receive all the records returned
by the consumer **poll** in one go.

To achieve this you need to set
`mp.messaging.incoming.$channel.batch=true` **and** specify a compatible
container type to receive all the data:

``` java
{{ insert('kafka/inbound/KafkaRecordBatchPayloadExample.java', 'code') }}
```

The incoming method can also receive `Message<List<Payload>` or `ConsumerRecords<Key, Payload>` types, They
give access to record details such as offset or timestamp :

``` java
{{ insert('kafka/inbound/KafkaRecordBatchExample.java', 'code') }}
```

Note that the successful processing of the incoming record batch will
commit the latest offsets for each partition received inside the batch.
The configured commit strategy will be applied for these records only.

Conversely, if the processing throws an exception, all messages are
*nacked*, applying the failure strategy for all the records inside the
batch.

### Accessing metadata of batch records

When receiving records in batch mode, the metadata of each record is accessible through the `IncomingKafkaRecordBatchMetadata` :

``` java
{{ insert('kafka/inbound/KafkaRecordBatchExample.java', 'batch') }}
```

Like in this example, this can be useful to propagate the tracing information of each record.

## Manual topic-partition assignment

The default behavior of Kafka incoming channels is to subscribe to one or more topics in order to receive records from the Kafka broker.
Channel attributes `topic` and `topics` allow specifying topics to subscribe to,
or `pattern` attribute allows to subscribe to all topics matching a regular expression.
Subscribing to topics allows partitioning consumption of topics by dynamically assigning (rebalancing) partitions between members of a consumer group.

The `assign-seek` configuration attribute allows manually assigning topic-partitions to a Kafka incoming channel,
and optionally seek to a specified offset in the partition to start consuming records.
If `assign-seek` is used, the consumer will not be dynamically subscribed to topics,
but instead will statically assign the described partitions.
In manual topic-partition rebalancing doesn't happen and therefore rebalance listeners are never called.

The attribute takes a list of triplets separated by commas: `<topic>:<partition>:<offset>`.

For example, the following configuration

```properties
mp.messaging.incoming.data.assign-seek=topic1:0:10, topic2:1:20
```

assigns the consumer to:
- Partition 0 of topic 'topic1', setting the initial position at offset 10.
- Partition 1 of topic 'topic2', setting the initial position at offset 20.

The topic, partition, and offset in each triplet can have the following variations:
- If the topic is omitted, the configured `topic` will be used.
- If the offset is omitted, partitions are assigned to the consumer but won't be seeked to offset.
- If offset is 0, it seeks to the beginning of the topic-partition.
- If offset is -1, it seeks to the end of the topic-partition.


## Stateful processing with Checkpointing

!!!danger "Deprecated"
    Checkpointing is deprecated and will be removed in a future version.

The `checkpoint` commit strategy allows for a Kafka incoming channel to
manage topic-partition offsets, not by committing on the Kafka broker,
but by persisting consumers' advancement on a
[_state store_](#implementing-state-stores).

In addition to that, if the consumer builds an internal state as
a result of consumed records, the topic-partition offset persisted
to the state store can be associated with a _processing state_,
saving the local state to the persistent store. When a consumer
restarts or consumer group instances scale, i.e. when new partitions
get assigned to the consumer, the checkpointing works by resuming the
processing from the latest offset and its saved state.

The `@Incoming` channel consumer code can manipulate the processing
state through the `CheckpointMetadata` API:

``` java
{{ insert('kafka/inbound/KafkaCheckpointExample.java', 'code') }}
```

The `transform` method allows applying a transformation function to
the current state, producing a changed state and registering it
locally for checkpointing. By default, the local state is synced
(persisted) to the state store periodically, period specified by
`auto.commit.interval.ms`, (default: 5000). If `persistOnAck` flag
is given, the latest state is persisted to the state store eagerly
on message acknowledgment. The `setNext` method works similarly
directly setting the latest state.

The `checkpoint` commit strategy tracks when a processing state
is last persisted for each topic-partition. If an outstanding state
change can not be persisted for `checkpoint.unsynced-state-max-age.ms`
(default: 10000), the channel is marked unhealthy.

Where and how processing states are persisted is decided by the
state store implementation. This can be configured on the incoming
channel using `checkpoint.state-store` configuration property,
using the state store factory identifier name.
The serialization of state objects depends on the state store
implementation. In order to instruct state stores for serialization
can require configuring the type name of state objects
using `checkpoint.state-type` property.

In order to keep Smallrye Reactive Messaging free of persistence-related
dependencies, this library includes only a default state store named `file`.
It is based on Vert.x Filesystem API and stores the processing state
in Json formatted files, in a local directory configured by the
`checkpoint.file.state-dir` property. State files follow the naming
scheme `[consumer-group-id]:[topic]:[partition]`.

### Implementing State Stores

State store implementations are required to implement `CheckpointStateStore`
interface, and provide a managed bean implementing
`CheckpointStateStore.Factory`, identified with `@Identifier` bean
qualifier indicating the name of the state-store.
The factory bean identifier indicates the name to configure on
`checkpoint.state-store` config property.
The factory is discovered as a CDI managed bean and state store is
created once per channel:

``` java
{{ insert('kafka/inbound/MyCheckpointStateStore.java') }}
```

The checkpoint commit strategy calls the state store in following events:

- `fetchProcessingState` : on partitions assigned, to seek the consumer to the latest offset.
- `persistProcessingState` on partitions revoked, to persist the state of last processed record.
- `persistProcessingState` on message acknowledgement, if a new state is set during the processing and `persistOnAck` flag is set.
- `persistProcessingState` on `auto.commit.interval.ms` intervals, if a new state is set during processing.
- `persistProcessingState` on channel shutdown.
- `close` on channel shutdown.


## Receiving Kafka Records Using Kafka Queues (Share Groups)

!!!warning "Experimental"
    Kafka Queues (Share Groups) support is experimental.

[Kafka Share Groups](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932) provide a new consumption model where records from a topic are cooperatively distributed across consumers without explicit partition assignment.
Unlike traditional consumer groups, share groups do not require managing offsets or partition rebalancing -- the broker handles record distribution and acquisition locks automatically.

This is useful for **queue-like** workloads where you want records to be processed by exactly one consumer in a group, without worrying about partition count or consumer coordination.

### Enabling Share Groups

To enable share group consumption on a channel, set the `share-group.enabled` attribute to `true`:

```properties
mp.messaging.incoming.queue.connector=smallrye-kafka
mp.messaging.incoming.queue.topic=prices
mp.messaging.incoming.queue.value.deserializer=org.apache.kafka.common.serialization.DoubleDeserializer
mp.messaging.incoming.queue.share-group.enabled=true # <1>
```

1. Enables share group consumption for this channel.

Then consume records as usual:

``` java
{{ insert('kafka/inbound/KafkaShareGroupConsumer.java') }}
```

By default, successfully processed records are acknowledged with `ACCEPT`.
If the processing method throws an exception, the record is released (`RELEASED`) and will be attempted for re-delivery.

### Controlling Acknowledgement

Share groups support four acknowledgement types for each record:

- **`ACCEPT`** Record processed successfully (default on ack).
- **`RELEASE`** Record could not be processed; release it for re-delivery to another consumer (default on nack).
- **`REJECT`** Record is permanently rejected and will not be re-delivered.
- **`RENEW`** Extend the acquisition lock for long-running processing (managed automatically when processing timeout is enabled).

You can control the acknowledgement type using the `ShareGroupAcknowledgement` metadata, which is injected as a parameter in the consuming method:

``` java
{{ insert('kafka/inbound/KafkaShareGroupAckExample.java', 'code') }}
```

When the message is acked (or method completes normally), the connector uses the acknowledgement type set on `ShareGroupAcknowledgement`.
If no type is explicitly set, the default is `ACCEPT`.

When calling `nack()` on the `Message`, you can pass the desired acknowledgement type via metadata:

``` java
{{ insert('kafka/inbound/KafkaShareGroupNackExample.java', 'code') }}
```

If no metadata is provided on nack, the default acknowledgement type is `RELEASE`.
This can be changed using the `share-group.failure-acknowledgement-type` attribute:

```properties
mp.messaging.incoming.queue.share-group.enabled=true
mp.messaging.incoming.queue.share-group.failure-acknowledgement-type=reject # <1>
```

1. Nacked records are permanently rejected instead of released for re-delivery.

### Handling Deserialization Failures

When `fail-on-deserialization-failure` is set to `false`, records that fail deserialization are not forwarded to the consumer method.
They are automatically nacked using the acknowledgement type configured by `share-group.failure-deserialization-acknowledgement-type` (default: `reject`).

```properties
mp.messaging.incoming.queue.share-group.enabled=true
mp.messaging.incoming.queue.fail-on-deserialization-failure=false # <1>
mp.messaging.incoming.queue.share-group.failure-deserialization-acknowledgement-type=reject # <2>
```

1. Deserialization failures do not kill the application.
2. Records that fail deserialization are permanently rejected (default).

A custom `DeserializationFailureHandler` can override the acknowledgement type per record by setting the `deserialization-failure-share-ack-type` header
to the set `AcknowledgeType` value (e.g., `RELEASE`, `REJECT`, `ACCEPT`).

### Acquisition Lock Renewal and Processing Timeout

Each record acquired by a share group consumer has a time-limited **acquisition lock** (default 30 seconds, configured on the broker via `group.share.record.lock.duration.ms`).
If the consumer does not acknowledge the record before the lock expires, the broker automatically releases it for re-delivery.

The connector can periodically send `RENEW` acknowledgements to extend the lock for records still being processed.
This is controlled by the `share-group.unprocessed-record-max-age.ms` attribute:

- When set to a value greater than `0` (default: `60000`), the connector enables **processing timeout monitoring**:
    - Records still in progress are periodically renewed to prevent lock expiry.
    - If a record exceeds the configured timeout, the connector reports a failure and marks the channel as unhealthy.
- When set to `0`, processing timeout monitoring is disabled. No `RENEW` acknowledgements are sent. If processing exceeds the broker's lock duration, the record will be automatically released and re-delivered.

```properties
mp.messaging.incoming.queue.share-group.enabled=true
mp.messaging.incoming.queue.share-group.unprocessed-record-max-age.ms=30000 # <1>
```

1. Records not processed within 30 seconds trigger a failure report.

### Batch Mode

Share groups support batch consumption. Set `batch=true` to receive all records from a single poll as a batch:

```properties
mp.messaging.incoming.queue.share-group.enabled=true
mp.messaging.incoming.queue.batch=true
```

When a batch is acknowledged, all individual records in the batch are acknowledged.
When a batch is nacked, all records are nacked with the specified acknowledgement type.

You can control the acknowledgement type per record within a batch using the `ShareGroupAcknowledgement` metadata accessible through `IncomingKafkaRecordBatchMetadata`:

``` java
{{ insert('kafka/inbound/KafkaShareGroupBatchAckExample.java', 'code') }}
```

Each record in the batch has its own `ShareGroupAcknowledgement` instance.
When the batch is acked, each record is individually acknowledged using its configured type.
This allows accepting some records while rejecting or releasing others within the same batch.

### Incompatible Configuration

The following configuration attributes are not supported with share groups and will be ignored:

- `pattern` Share groups subscribe to explicit topics only.
- `assign-seek` Share groups do not support manual partition assignment.
- `partitions` Share groups handle record distribution automatically; multiple consumer instances are not needed.
- `commit-strategy` Share groups use their own acknowledgement mechanism.
- `failure-strategy` Share groups use their own failure handling based on `AcknowledgeType`.
- `consumer-rebalance-listener.name` Share groups do not have traditional partition rebalancing.

If any of these are configured alongside `share-group.enabled=true`, a warning is logged at startup.

## Graceful Shutdown

Kafka channels use the framework [graceful shutdown](../concepts/graceful-shutdown.md), enabled by default
(`graceful-shutdown=true`).
On shutdown, each incoming channel stops delivering records and waits, up to its drain timeout
(`graceful-shutdown.drain-timeout`, 10 seconds by default), until the records delivered are acknowledged or nacked.
Then the connector commits the offsets of the records processed, terminates the failure strategy,
and, once the outgoing channels are drained too, closes the consumer.

While the channel is paused, the consumer keeps polling, so it stays in the consumer group.
The records it fetches fill the queue of the channel, up to `max-queue-size-factor` times `max.poll.records`,
then the partitions are paused (see [Backpressure with Pause/Resume](#backpressure-with-pauseresume)).
These records are neither delivered nor committed, so they are consumed again after a restart.
With `pause-if-no-requests=false`, the queue is not bounded: the consumer keeps fetching records into memory
for the whole drain.

In batch mode, the drain waits for the batch: acknowledge the batch, not the records it contains.

With `graceful-shutdown=false`, the channel is neither paused nor drained, and the offsets of the records
processed are committed when the channel closes.

### Changes from previous versions

Before the framework graceful shutdown, the Kafka connector handled the shutdown itself, in a
`@BeforeDestroyed(ApplicationScoped.class)` observer. The behavior changed as follows:

- **What the shutdown waits for.** The connector used to pause the assigned partitions, then wait twice the
  `poll-timeout` (2 seconds by default), even when no record was in flight. Only the `throttled` commit strategy
  then waited for the records still being processed, up to `auto.commit.interval.ms` (5 seconds by default).
  Now, every commit strategy waits until the records delivered are acknowledged, without a fixed wait,
  up to the drain timeout (10 seconds by default).
- **Order.** The sources and sinks used to be closed together. Now the incoming channels are drained and their
  offsets committed first, then the outgoing channels are drained, then the channels and the connector are closed.
- **Outgoing channels** are drained too, see [Writing Kafka Records](writing-kafka-records.md#graceful-shutdown).
- **Logs.** `SRMSG18243`, `SRMSG18244` and `SRMSG18245` (records still unprocessed after the closing timeout)
  are no longer logged. A drain that times out logs `SRMSG00246` with the number of messages still in flight.

## Configuration Reference

{{ insert('../../../target/connectors/smallrye-kafka-incoming.md') }}

You can also pass any property supported by the underlying [Kafka
consumer](https://kafka.apache.org/documentation/#consumerconfigs).

For example, to configure the `max.poll.records` property, use:

``` properties
mp.messaging.incoming.[channel].max.poll.records=1000
```

Some consumer client properties are configured to sensible default
values:

If not set, `reconnect.backoff.max.ms` is set to `10000` to avoid high
load on disconnection.

If not set, `key.deserializer` is set to
`org.apache.kafka.common.serialization.StringDeserializer`.

The consumer `client.id` is configured according to the number of
clients to create.

!!! warning "Deprecated"
    The `partitions` property (`mp.messaging.incoming.[channel].partitions`) and the associated `requests` property are **deprecated**.
    Use the `concurrency` channel attribute instead, which creates distinct indexed channels with their own consumer.

-   If a `client.id` is provided, it is used as-is or suffixed with
    client index if the deprecated `partitions` property is set.

-   If a `client.id` is not provided, it is generated as
    `kafka-consumer-[channel][-index]`.
