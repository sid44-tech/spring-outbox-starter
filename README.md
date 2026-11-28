# spring-outbox-starter

A Spring Boot starter for the **transactional outbox pattern**. Your service writes an
event in the same database transaction as its business data; a relay publishes it to
Kafka, RabbitMQ or Amazon SQS afterwards, with retries, a dead-letter state and
per-aggregate ordering.

```java
@Transactional
public Order placeOrder(String customerId, BigDecimal amount) {
    Order order = orderRepository.save(new Order(...));

    outboxPublisher.publish(OutboxMessage.builder()
            .destination("orders")
            .aggregate("Order", order.getId())
            .payload(new OrderPlaced(order.getId(), customerId, amount))
            .build());

    return order;
}
```

## The problem

Here is an order service that looks fine:

```java
@Transactional
public void placeOrder(Order order) {
    orderRepository.save(order);
    kafkaTemplate.send("orders", new OrderPlaced(order.getId()));
}
```

It is broken in a subtle way. `@Transactional` makes the *database* work atomic, but
Kafka is not part of that transaction:

* If the send succeeds and the commit then fails, downstream services hear about an
  order that does not exist.
* If the commit succeeds and the send fails, or the process dies between the two, the
  order exists but nobody ever hears about it.

There is no way to make a database and a message broker commit atomically together.
Moving the send after the commit doesn't help either; you just move the crash window.

## The fix

Don't talk to the broker inside the transaction. Instead, insert the event into an
**outbox table** in the same database. The order row and the event row are now just
two inserts in one transaction, so they commit or roll back together.

A separate **relay** reads unpublished rows from the outbox table, sends them to the
broker and marks them as published. If the relay crashes halfway, it picks the rows up
again on restart. Delivery is therefore **at-least-once**, and consumers deduplicate
using the event id.

```
  @Transactional placeOrder()               relay (background thread)
 ┌────────────────────────────┐         ┌──────────────────────────────┐
 │ INSERT INTO orders ...     │         │ SELECT ... FOR UPDATE        │
 │ INSERT INTO outbox_event...│──commit─▶│        SKIP LOCKED           │──▶ Kafka / RabbitMQ / SQS
 └────────────────────────────┘         │ send, then mark PUBLISHED    │
                                        └──────────────────────────────┘
```

This starter packages the parts teams usually hand-roll: the table, the publisher, the
relay loop, locking between instances, retries with backoff, and cleanup.

## Quick start

Requirements: Java 21, Spring Boot 3.4, PostgreSQL.

1. Add the starter and the client for your broker:

   ```xml
   <dependency>
       <groupId>io.github.sid44-tech</groupId>
       <artifactId>outbox-spring-boot-starter</artifactId>
       <version>0.1.0-SNAPSHOT</version>
   </dependency>

   <!-- pick one -->
   <dependency>
       <groupId>org.springframework.kafka</groupId>
       <artifactId>spring-kafka</artifactId>
   </dependency>
   ```

2. Have Flyway on the classpath (`flyway-core` and `flyway-database-postgresql`) and
   the outbox table is created on startup. Or create it yourself, see
   [Schema](#schema).

3. Inject `OutboxPublisher` and call `publish(..)` from a transactional method, as in
   the example at the top.

That's it. The relay starts with the application and publishes every second (or
faster under load).

## How it works

### Writing: `OutboxPublisher`

`OutboxPublisher.publish(message)` serializes the payload (with your application's
`ObjectMapper`) and inserts a row through a `JdbcTemplate`. `JdbcTemplate` gets its
connection through Spring's `DataSourceUtils`, which returns the connection already
bound to the current transaction by `TransactionSynchronizationManager`. That works the
same with a `DataSourceTransactionManager` or a `JpaTransactionManager`, so the outbox
row always lands in the caller's transaction.

Calling `publish(..)` **outside** a transaction throws `IllegalTransactionStateException`.
Without a transaction the insert would auto-commit by itself, and we'd be back to the
dual-write problem.

Each event gets a random UUID. It is returned from `publish(..)` and sent along to the
broker as the `outbox-event-id` header.

### Relaying: `OutboxRelay`

Every poll, in one transaction, the relay:

1. Claims a batch of due events:

   ```sql
   SELECT ... FROM outbox_event e
   WHERE e.status = 'PENDING'
     AND e.next_attempt_at <= now
     AND NOT EXISTS (SELECT 1 FROM outbox_event earlier
                     WHERE earlier.aggregate_type = e.aggregate_type
                       AND earlier.aggregate_id   = e.aggregate_id
                       AND earlier.status = 'PENDING'
                       AND earlier.sequence_number < e.sequence_number)
   ORDER BY e.sequence_number
   LIMIT 100
   FOR UPDATE OF e SKIP LOCKED
   ```

2. Sends each event and waits for the broker to acknowledge it.
3. Marks it `PUBLISHED`, or records the failure.

**`FOR UPDATE SKIP LOCKED`** is what makes it safe to run the relay on every instance of
your service. Rows locked by one instance are skipped by the others instead of
blocking them or being published twice.

**The `NOT EXISTS`** keeps events for the same aggregate in order: only the oldest
pending event of an aggregate can be claimed. If `OrderCreated` is waiting for a retry,
or is locked by another instance, `OrderPaid` for the same order waits behind it.

**Retries** use exponential backoff (1s, 2s, 4s, ... capped at 10 minutes). After
`max-attempts` failures (10 by default) the event is marked `DEAD` and the relay stops
trying. A dead event no longer blocks its aggregate. Dead events stay in the table
until someone looks at them.

When a poll finds work, the relay keeps going batch after batch until nothing is due,
so a backlog drains as fast as the broker will take it.

### Cleaning up

Published events are deleted after `outbox.retention.published-ttl` (7 days by
default). Pending and dead events are never deleted automatically.

## Brokers

The broker is picked from what is on the classpath. If you have more than one client,
set `outbox.broker` (`kafka`, `rabbitmq` or `sqs`). You can also define your own
`OutboxMessageSender` bean to publish anywhere else.

Every message carries these headers (Kafka headers, AMQP headers, SQS message
attributes):

| Header                  | Value                        |
|-------------------------|------------------------------|
| `outbox-event-id`       | unique id, for deduplication |
| `outbox-event-type`     | e.g. `OrderPlaced`           |
| `outbox-aggregate-type` | e.g. `Order`                 |
| `outbox-aggregate-id`   | e.g. the order id            |

plus any headers you added with `OutboxMessage.Builder.header(..)`.

### Kafka

Used when `spring-kafka` is present. Destination = topic. The record key is the
aggregate id, so all events for an aggregate go to the same partition and stay in
order. The relay reuses Spring Boot's producer settings (`spring.kafka.*`) but always
sends with String serializers, since the payload is already serialized.

### RabbitMQ

Used when `spring-rabbit` is present. Destination is `exchange/routingKey`, or just a
queue name to go through the default exchange.

Turn on publisher confirms, otherwise a publish only means "written to the socket":

```yaml
spring:
  rabbitmq:
    publisher-confirm-type: simple
```

The sender then waits for the broker's confirm before marking the event published.

### Amazon SQS

Used when the AWS SDK v2 `sqs` module is present **and** you define an `SqsClient`
bean (Spring Boot doesn't configure AWS clients for you). Destination is a queue name
or URL. For FIFO queues the aggregate becomes the `MessageGroupId` and the event id
the `MessageDeduplicationId`.

## Consumers must deduplicate

At-least-once means a consumer will occasionally get the same event twice, for example
when the relay sends an event and then crashes before marking it published. Make
handlers idempotent, or keep track of the event ids you have seen. The example app does
the latter with a `processed_event` table:

```java
@Transactional
public boolean handle(UUID eventId, String eventType, String payload) {
    // INSERT ... ON CONFLICT DO NOTHING; 0 rows means we've seen it
    if (!processedEvents.markProcessed(eventId)) {
        return false;
    }
    // ... do the work in the same transaction
    return true;
}
```

## Schema

With Flyway on the classpath the starter runs its own migrations from
`classpath:db/outbox/postgresql` on startup. It uses a separate Flyway instance and
history table (`outbox_event_schema_history`), so it never interferes with your
application's own migrations or version numbers.

If you would rather own the table, set `outbox.schema.initialize=false` and copy the
SQL from
[`V1__create_outbox_table.sql`](outbox-core/src/main/resources/db/outbox/postgresql/V1__create_outbox_table.sql)
and
[`V2__index_published_events.sql`](outbox-core/src/main/resources/db/outbox/postgresql/V2__index_published_events.sql)
into your migrations, replacing `${table}` with the table name.

## Configuration

| Property                                 | Default        | Description                                          |
|------------------------------------------|----------------|------------------------------------------------------|
| `outbox.enabled`                         | `true`         | Turn the whole thing off.                            |
| `outbox.table-name`                      | `outbox_event` | Name of the outbox table.                            |
| `outbox.broker`                          |                | `kafka`, `rabbitmq` or `sqs` if several are present. |
| `outbox.schema.initialize`               | `true`         | Create the table with Flyway on startup.             |
| `outbox.relay.enabled`                   | `true`         | Run the relay in this instance.                      |
| `outbox.relay.poll-interval`             | `1s`           | Pause between polls when there is nothing to do.     |
| `outbox.relay.batch-size`                | `100`          | Events claimed per transaction.                      |
| `outbox.relay.max-attempts`              | `10`           | Failures before an event is marked `DEAD`.           |
| `outbox.relay.send-timeout`              | `10s`          | How long to wait for the broker to acknowledge.      |
| `outbox.relay.backoff.initial-delay`     | `1s`           | Delay before the first retry.                        |
| `outbox.relay.backoff.multiplier`        | `2.0`          | Growth factor of the retry delay.                    |
| `outbox.relay.backoff.max-delay`         | `10m`          | Maximum retry delay.                                 |
| `outbox.retention.enabled`               | `true`         | Periodically delete published events.                |
| `outbox.retention.published-ttl`         | `7d`           | How long to keep published events.                   |
| `outbox.retention.interval`              | `1h`           | How often the cleanup runs.                          |

## Guarantees and limitations

Worth knowing before you rely on it:

* **At-least-once, not exactly-once.** See above; consumers must deduplicate.
* **Ordering is per aggregate**, by the order rows were *inserted*. Two transactions
  that write events for the same aggregate concurrently can commit in the opposite
  order to their inserts. In practice the aggregate's own row lock (you are updating
  the order, after all) serializes them, but the outbox can't guarantee that for you.
* **One poison event holds back its aggregate** until it is retried successfully or
  marked `DEAD`. Events for other aggregates are not affected.
* **Locks are held while sending.** The relay keeps its batch locked for the duration
  of the broker calls. With the defaults (100 events, 10s timeout) a broker outage can
  keep a transaction open for a while; lower `batch-size` or `send-timeout` if that
  matters.
* **Publish latency is up to `poll-interval`** when the relay is idle.
* **PostgreSQL only** for now. The claim query uses `FOR UPDATE SKIP LOCKED`, which
  MySQL 8 also supports, so a MySQL dialect would mostly be a different migration.

## Where to take it next

Deliberately left out of this first version:

* A `@PublishEvent` annotation (AOP) as sugar on top of `OutboxPublisher`, e.g.
  publishing the method's return value.
* Actuator metrics: backlog size, dead events, publish latency.
* Waking the relay right after commit with a `TransactionSynchronization` instead of
  waiting for the next poll.
* Liquibase support and more databases.
* Sending Kafka batches asynchronously instead of one acknowledged send at a time.
* Publishing to Maven Central.

## Running the example

[`examples/order-service`](examples/order-service) is a small Spring Boot app with
JPA and Kafka. `POST /orders` saves an order and publishes `OrderPlaced` through the
outbox; a listener in the same app consumes it and deduplicates on the event id.

```bash
docker compose -f examples/order-service/docker-compose.yml up -d
```

```bash
./mvnw install -DskipTests
```

```bash
./mvnw -pl examples/order-service spring-boot:run
```

```bash
curl -X POST localhost:8080/orders -H 'Content-Type: application/json' -d '{"customerId":"c-1","amount":19.99}'
```

Watch the log: the relay publishes the event and the listener picks it up. Then stop
Kafka (`docker compose ... stop kafka`), place a few more orders and look at the
`outbox_event` table: the orders are saved, the events wait with growing
`next_attempt_at`, and they go out as soon as Kafka is back.

## Building

```bash
./mvnw verify
```

The tests run against a real PostgreSQL through Testcontainers, so Docker must be
running.

## Project layout

| Module                             | Contents                                                       |
|------------------------------------|----------------------------------------------------------------|
| `outbox-core`                      | Publisher, JDBC repository, relay, broker senders, SQL schema. |
| `outbox-spring-boot-autoconfigure` | Auto-configuration and `outbox.*` properties.                  |
| `outbox-spring-boot-starter`       | The dependency applications add.                               |
| `examples/order-service`           | Example application.                                           |

## License

[MIT License](LICENSE)
