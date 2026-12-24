# INFYMQ

A durable, transactional message queuing broker.

Through **milestone 4** it has a durable core, a binary wire protocol with a Netty listener, a Java
client, and a Jakarta Messaging 3.1 provider — so an existing JMS application can be pointed at it
without being rewritten. There is no security, clustering or admin console yet; see
[Roadmap](#roadmap). It is not wire-compatible with IBM MQ and does not try to be.

## What it guarantees today

- **Assured delivery.** A persistent message that `put` returned normally for is on stable storage.
  It survives `kill -9` and it survives power loss.
- **At-least-once delivery.** A message is delivered until a consumer acknowledges it. A consumer
  that dies holding one loses its lease, and the message is offered to somebody else.
- **Atomic transactions.** The puts and acknowledgements in a transaction take effect together or
  not at all, across a crash as well as in normal running.
- **Bounded poison messages.** A message that repeatedly fails is moved to a dead letter queue
  rather than retried forever, and its backout count is not reset by a restart.

It is at-least-once rather than exactly-once on purpose. A consumer can die between doing its work
and acknowledging it, and no broker can tell that apart from dying before doing the work. Consumers
needing exactly-once deduplicate on `Message.id()`, which is stable across redeliveries.

## Design

```
  application
       |
  jakarta.jms interfaces                                   infymq-jms
  Connection / Session / Producer / Consumer
       |
  InfyMqClient / ClientTransaction                         infymq-client
  reconnection, correlation, session epoch
       |
      TCP
       v
                   InfyMqServer            infymq-server
                   acceptors / IO / broker pools
                         |
                   CommandFrameDecoder  ──  FrameCodec    infymq-protocol
                   BrokerChannelHandler      Command/Response
                         |
                   CommandHandler + Session
                         |
                         v
                      QueueManager                        infymq-core
             (one lock, log-before-apply, recovery)
                  |              |             |
         MessageQueue     TransactionManager   WriteAheadLog
      ready set + leases     open txns          segments
                                                   |
                                               LogSegment
                                        framing, CRC32C, torn tails
```

Five modules, in dependency order: `infymq-core` knows nothing of the network, `infymq-protocol`
knows nothing of the broker, `infymq-server` joins them, `infymq-client` speaks the protocol, and
`infymq-jms` maps Jakarta Messaging onto the client. Each depends only on the ones above it.

**Everything durable is written and forced before it is visible.** In-memory state is never ahead
of disk. Disk ahead of memory is fine and is exactly what recovery resolves.

### On-disk format

```
segment   magic "INFYMQ\0\0" (8) | formatVersion (4) | baseSequence (8)
frame     payloadLength (4) | crc32c (4) | type + payload (payloadLength)
```

The checksum covers the type and payload, so a damaged length prefix is caught by a bounds check
and a damaged payload by the checksum.

### Torn tails versus corruption

These are different failures and are treated differently.

- A **torn tail** — a partial final frame, left by a process killed mid-append — is truncated back
  to the last intact record. That is precisely the point the caller was last told was durable.
- **Corruption elsewhere** — a bad checksum with valid log behind it — stops the broker. Guessing
  at the contents of a damaged log is not an acceptable way to serve a queue.

They are told apart by position: a frame that fails with no bytes after it was interrupted, while
one with further valid records behind it was damaged after being written.

### Recovery

Replay is a pure function of the log. Records carrying a transaction id are buffered until their
fate is known; a commit record applies them and a rollback discards them. Anything still buffered
when the log ends belonged to a transaction that was open when the broker stopped, and is
discarded — no commit record means the client was never told it committed.

Leases are deliberately **not** logged. A delivery attempt is not durable state, and logging one
would double the write cost of every message for no guarantee gained. A message that was in flight
at the moment of a crash simply returns to the ready set.

### Durability knob

`SyncPolicy` is the one place durability trades against throughput, so it is explicit rather than a
buried default:

| Policy     | Survives process kill | Survives power loss | Use |
|------------|----------------------|---------------------|-----|
| `ALWAYS`   | yes                  | yes                 | assured delivery; the only policy that honours the guarantee above |
| `INTERVAL` | yes                  | bounded loss        | where producers can replay |
| `NEVER`    | yes                  | no                  | tests and non-persistent queues |

## Wire protocol

A framed, versioned binary protocol of INFYMQ's own. Own protocol first so the format is ours to
evolve; AMQP 1.0 comes later for interoperability.

```
frameLength    int32   bytes following this field, at most 16 MiB
type           uint8   command or response code
flags          uint8   reserved, must be zero
correlationId  int32   client-assigned, echoed untouched
payload        bytes   type-specific
```

The length prefix comes first so a reader can frame the stream without understanding anything else
— which is what lets the version be negotiated *inside* the protocol rather than outside it.
Response codes have the high bit set, so a captured frame is obviously a request or an answer.
`correlationId` carries no meaning for the server; it exists so a client can pipeline.

| Command | Answer |
|---|---|
| `Connect` | `Connected`, or `Error(UNSUPPORTED_VERSION)` |
| `DefineQueue` | `Ok`, or `Error(QUEUE_EXISTS)` |
| `Put` | `PutAccepted(messageId)` |
| `Get(queue, waitMillis)` | `Delivered`, or `NoMessage` once the wait runs out |
| `Ack` / `Nack` | `Ok`, or `Error(LEASE_LAPSED)` |
| `BeginTransaction` | `TransactionBegun(txnId)` |
| `CommitTransaction` / `RollbackTransaction` | `Ok` |
| `QueueStats` | `Stats` |
| `Ping` | `Pong` |

Rules worth stating:

- **`Connect` comes first.** Anything before it is refused with `NOT_CONNECTED`.
- **Transactions belong to a connection.** One client cannot commit, roll back or write to another's
  transaction. An id belonging to another session and an id that never existed are answered
  identically, so transaction ids cannot be probed for.
- **A disconnect releases everything.** Open transactions are rolled back and leased messages are
  returned at once, rather than after every lease has lapsed.
- **A malformed frame is answered, then the connection closes.** Framing is lost after a protocol
  error, so nothing after it can be trusted to be a frame boundary — but the client is told what was
  wrong first, because a dropped connection is indistinguishable from a network fault.
- **`NoMessage` is not an error.** An empty queue is a normal outcome.
- **A `Get` may wait on the server.** With a positive `waitMillis` the server parks the request and
  answers the moment a message arrives on that queue, rather than making the client poll. One
  delivery pump per queue serialises the parked requests, so two waiting consumers cannot be handed
  the same message. A consumer that gives up and a message that arrives can still race; the server
  hands such a message straight back for redelivery rather than dropping it. `waitMillis = 0` is the
  immediate form, which is what `receiveNoWait()` needs.
- **Every length is bounds-checked.** Each one is a number a client chose; a declared length longer
  than the frame is refused before anything is allocated for it.

### Threading

Queue manager operations block on `fsync`, so the server runs three pools: acceptors, I/O threads
that never touch the broker, and broker threads that are allowed to block. The broker pool pins each
channel to one thread for its lifetime, so a client's commands take effect in the order it sent
them. Throughput is bounded by the core's single lock, not by these pools.

## Running the broker

```bash
mvn -q package
java -cp "infymq-server/target/classes:infymq-protocol/target/classes:infymq-core/target/classes:$(cat cp.txt)" \
     com.infymq.server.Launcher --data ./infymq-data --port 7999
```

```
  --data DIR      data directory (default: ./infymq-data)
  --port N        TCP port, 0 for any free port (default: 7999)
  --bind ADDRESS  interface to bind (default: 127.0.0.1)
  --sync POLICY   ALWAYS | INTERVAL | NEVER (default: ALWAYS)
```

Every default is the one that cannot lose a message or expose a queue by accident. **Binding beyond
loopback exposes an unauthenticated broker** — there is no TLS, authentication or authorization yet,
so that bind logs a warning and should wait for milestone 5.

## Using the client

```java
ClientConfig config = ClientConfig.of("localhost", 7999, "orders-service");

try (InfyMqClient client = InfyMqClient.connect(config)) {
    client.defineQueueIfAbsent(QueueDefinition.persistent("ORDERS"));

    // Durable on return.
    client.put("ORDERS", "order-4711");

    // Wait up to five seconds for work.
    InfyMqMessage order = client.receive("ORDERS", Duration.ofSeconds(5)).orElseThrow();
    process(order);
    client.acknowledge(order);

    // Consume one message and produce another as a single atomic step.
    try (ClientTransaction txn = client.beginTransaction()) {
        InfyMqMessage next = client.get("ORDERS").orElseThrow();
        txn.acknowledge(next);
        txn.put("SHIPPING", shipmentFor(next));
        txn.commit();
    }
}
```

One client holds one connection and pipelines over it, and is safe to share between threads. A pool
of threads sharing one client is the right shape; a pool of clients usually is not.

`ClientTransaction` is `AutoCloseable` and **rolls back when closed unresolved**, so an early return
or a thrown exception cannot strand messages. Committing has to be said explicitly — which is the
right way round, since forgetting to commit loses work that was never promised, while forgetting to
roll back hides messages from every other consumer.

### Reconnection restores the connection, not the session

This is the part worth reading before using the client in anger. When a connection drops, the broker
**immediately** rolls back that session's open transactions and returns the messages it was holding.
Reconnecting gets a *new* session, so a transaction or a received message from before the drop refers
to work the broker has already undone.

The client numbers every connection and refuses to pretend otherwise:

```
refused  stale ack: message 3 on ORDERS arrived on an earlier connection (session 1, now 2);
         the broker returned it for redelivery when that connection dropped, so acknowledging
         it now would acknowledge nothing
```

The alternative — committing a transaction that no longer exists, or acknowledging a message another
consumer is already working on — fails silently, which is far worse than a `SessionLostException`.

### What a failed `put` does not tell you

If `put` throws `ConnectionException` or `RequestTimeoutException`, the message **may or may not**
have been stored. The connection broke between sending and reading the answer, and nothing on the
client can tell which side of the broker's `fsync` that happened on.

A blind retry risks a duplicate; giving up risks losing the message. There is no third option without
an idempotency key the broker can deduplicate on, which the protocol does not yet carry. Until it
does, a producer that can tolerate neither should use a transaction: a commit that was not
acknowledged was not applied.

### Exceptions

Unchecked, and typed so a caller can branch without reading messages. JMS made these checked, and the
result in practice is a great deal of code that catches and swallows.

| Type | Means |
|---|---|
| `BrokerException` | The broker understood and refused. Carries the wire `ErrorCode`. |
| `ConnectionException` | The transport failed, or there was no connection. |
| `RequestTimeoutException` | The broker did not answer in time. |
| `SessionLostException` | A reconnection invalidated this transaction or message. |

## Using JMS

`infymq-jms` is a Jakarta Messaging 3.1 provider, so an application written against `jakarta.jms`
runs on INFYMQ without knowing what is underneath it.

```java
ConnectionFactory factory = new InfyMqConnectionFactory("localhost", 7999);

try (Connection connection = factory.createConnection()) {
    Session session = connection.createSession(Session.SESSION_TRANSACTED);
    Queue payments = session.createQueue("PAYMENTS");

    TextMessage message = session.createTextMessage("payment 1");
    message.setStringProperty("account", "ACC-1");
    session.createProducer(payments).send(message);
    session.commit();                    // nothing is visible before this

    connection.start();                  // delivery starts here, not before
    session.createConsumer(payments).setMessageListener(received -> handle(received));
}
```

A queue has to exist before JMS can use it; JMS has no way to create one, so define queues with
`infymq-client` or the broker's own configuration first.

### What is supported

Point-to-point queues, `TextMessage` and `BytesMessage`, priority, time to live, transacted
sessions, `AUTO_ACKNOWLEDGE`, `CLIENT_ACKNOWLEDGE` and `DUPS_OK_ACKNOWLEDGE`, synchronous
`receive()`, `MessageListener`, `start()`/`stop()` gating, `recover()`, and messages copied in from
another provider.

### What is refused, and why

Refused with a `JMSException` carrying `INFYMQ-UNSUPPORTED` and a sentence saying why — never
silently ignored, because an application that is told nothing assumes it got what it asked for.

| Not supported | Why |
|---|---|
| Topics, durable and shared subscriptions | There is no topic store, no subscription state and no fan-out; emulating them would mean dropping the guarantees the API promises. |
| Message selectors | The broker cannot filter, so a selector could only be applied after delivery — which would consume messages meant for another consumer. |
| `QueueBrowser` | No command reads a message without leasing it, so browsing would take messages away from real consumers. |
| `ObjectMessage` | It would deserialise whatever a sender put on a queue. Serialise into a `BytesMessage` instead. |
| `MapMessage`, `StreamMessage` | The wire format carries bytes and string properties; `BytesMessage` covers it. |
| Temporary destinations | The broker has no queue whose life is tied to a connection. |
| `JMSContext` | The simplified API hides when an acknowledgement is sent, which is the thing worth seeing. |
| Asynchronous send, delivery delay | The broker makes a message available as soon as it is logged, and this provider sends on the caller's thread. |
| `createConnection(user, password)` | The broker does not authenticate yet. Accepting credentials and not checking them would let an application believe its queues were protected. |

### Delivery mode against a per-queue store

JMS picks persistence per message; INFYMQ fixes it per queue. The two meet like this:

- `NON_PERSISTENT` to a persistent queue is **accepted**. Being stored more durably than asked for
  harms nobody and the specification permits it.
- `PERSISTENT` to a non-persistent queue is **refused**, with `INFYMQ-DURABILITY`. Accepting it
  would lose messages on a restart that the sender was told would survive one.

### Where the lease shows through

INFYMQ leases a message and expects the acknowledgement before the lease lapses, so each JMS
acknowledge mode becomes a policy for when that acknowledgement is sent:

| Mode | When the broker is told |
|---|---|
| `AUTO_ACKNOWLEDGE`, `DUPS_OK_ACKNOWLEDGE` | As the message is handed over: on return from `receive`, or after `onMessage` returns normally. A listener that throws does not acknowledge, so the message is redelivered. |
| `CLIENT_ACKNOWLEDGE` | On `Message.acknowledge()`, which settles every message the session has delivered — not just that one. |
| `SESSION_TRANSACTED` | On `commit()`. `rollback()` returns the messages for redelivery with their backout counts advanced. |

In every mode the lease is the limit. An application that holds a message past the queue's
visibility timeout will see it redelivered and its late acknowledgement refused; that is the
broker's contract and this provider does not hide it.

An indefinite `receive()` is made of bounded waits of five seconds, so that `close()` can bring a
blocked receive back — the broker cannot cancel a request it has already parked. Closing therefore
returns a blocked `receive()` within five seconds at worst.

## Using the core directly

```java
try (QueueManager manager = QueueManager.open(Path.of("data/qm1"))) {
    manager.defineQueue(QueueConfig.persistent("ORDERS"));

    // Durable on return.
    manager.put("ORDERS", "order-4711".getBytes(UTF_8));

    // Lease it, do the work, then confirm.
    Message message = manager.get("ORDERS").orElseThrow();
    process(message);
    manager.acknowledge("ORDERS", message.id());

    // Or make consuming one message and producing another a single atomic step.
    long txn = manager.beginTransaction();
    Message in = manager.get("ORDERS").orElseThrow();
    manager.acknowledge("ORDERS", in.id(), txn);
    manager.put("SHIPPING", derive(in), PutOptions.defaults().inTransaction(txn));
    manager.commit(txn);
}
```

Call `runHousekeeping()` on a timer to reclaim lapsed leases and drop expired messages. It takes
the clock as a constructor argument so tests drive expiry exactly instead of sleeping. Embedding the
core like this skips the protocol entirely; most applications want `infymq-client` instead.

## Building

Needs JDK 21 and Maven 3.9+.

```bash
mvn test        # 196 tests
mvn package
```

`JAVA_HOME`, `MAVEN_HOME` and `PATH` are set for the current user, so a newly opened terminal has
the toolchain already. `env.sh` does the same for a shell started before that was configured; it is
machine-specific and untracked.

## Tests

196 tests, with the weight on the failure cases rather than the happy path. Every suite above
`infymq-core` runs against a real broker on a real socket rather than a stub, because what breaks is
framing, correlation, and what happens when a connection drops — exactly the things a stub would be
written to agree with.

| Suite | Covers |
|-------|--------|
| `RecordCodecTest` | round-trips, non-ASCII text, bodies past the 64 KiB `writeUTF` ceiling, unknown record types |
| `LogSegmentTest` | framing, torn-tail truncation, zero-filled tails, mid-segment corruption, foreign files |
| `QueueManagerTest` | put/get/acknowledge, priority and FIFO ordering, transaction visibility, expiry |
| `RecoveryTest` | every test kills the broker with `stopAbruptly()` — no clean shutdown, nothing forced on the way out |
| `RedeliveryTest` | lapsed leases, acknowledgement after a lapse, poison messages, dead-letter atomicity across a crash, arrival counts that a redelivery must not inflate |
| `FrameCodecTest` | every command and response round-tripped, truncated frames, declared lengths that exceed the frame |
| `CommandHandlerTest` | one command at a time, with no Netty in the way |
| `ServerIntegrationTest` | real sockets: ordering per connection, malformed frames, what a disconnect releases |
| `LongPollTest` | parked requests: delivery on arrival, timeout, disconnect, two consumers on one queue, no leaked waiters |
| `InfyMqClientTest` | pipelining, correlation, timeouts, statistics |
| `ClientTransactionTest` | isolation between clients, rollback on an unresolved close |
| `ClientReconnectionTest` | a broker killed mid-flight: session epoch, refused stale work, held messages returned |
| `ReconnectPolicyTest` | backoff arithmetic, including the bounds |
| `JmsMessagingTest` | round trips, the headers the provider owns, read-only received messages, the durability refusal, foreign messages, every refusal carrying a reason |
| `JmsAcknowledgementTest` | *when* the acknowledgement actually reaches the broker, in each mode — the tests most likely to catch a provider that looks right |
| `JmsListenerTest` | asynchronous delivery, a listener that throws, `start()`/`stop()` gating, closing a blocked receive |

`RecoveryTest` is the suite that matters most. A clean `close()` rolls transactions back and forces
the log, so reopening after one proves very little; reopening after a kill proves the guarantee.

## Roadmap

Milestones 1 to 4 are complete: the durable core, the wire protocol and listener, the Java client,
and the Jakarta Messaging provider. In dependency order, what is left:

5. **Security.** TLS, authentication, and per-queue authorization. Needed before the broker is bound
   anywhere but loopback, and the reason the default bind is what it is.
6. **Operations.** Admin CLI and a control-plane API over the queue statistics already collected;
   log pruning once every message in a segment has been acknowledged.
7. **Availability.** Replication and failover. This is the largest piece and is why the log was
   built as an ordered, segmented, replayable sequence from the start.

### Known limits

- One lock serialises every operation. Deliberate: the durability argument is much easier to make
  and to test against a single serialised writer. It is the first thing to break up for throughput,
  and the log's one-writer design anticipates group commit.
- Every message is held in memory. Fine for queues that drain; it will not hold a deep backlog.
  Needs a paged message store.
- The log is never pruned, so the data directory grows without bound.
- An `IOException` from the log is treated as fatal by convention but not yet enforced — the queue
  manager should latch into a failed state and refuse further work.
- A JMS queue must be defined before it can be used; the JMS API cannot create one.
- A JMS consumer sees a message redelivered if it holds it past the queue's visibility timeout. The
  provider cannot extend a lease, because the protocol has no command to extend one.
- `Connection.stop()` does not wait for a listener already inside `onMessage` to return before it
  reports the connection stopped.
- The provider has not been run against the Jakarta Messaging TCK; the suites here are our own.
