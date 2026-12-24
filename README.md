# INFYMQ

A durable, transactional message queuing broker.

This is **milestone 1: the durable core**. It is the part that everything else depends on and the
part that cannot be retrofitted — a write-ahead log, crash-safe queue state, and local
transactions. There is no network listener, no clustering, and no admin console yet; see
[Roadmap](#roadmap).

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
  client ──TCP──>  InfyMqServer            infymq-server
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

Three modules, in dependency order: `infymq-core` knows nothing of the network, `infymq-protocol`
knows nothing of the broker, and `infymq-server` joins them.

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
| `Get` | `Delivered`, or `NoMessage` |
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
so that bind logs a warning and should wait for milestone 4.

## Using it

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
the clock as a constructor argument so tests drive expiry exactly instead of sleeping.

## Building

Needs JDK 21 and Maven 3.9+.

```bash
mvn test        # 51 tests
mvn package
```

`JAVA_HOME`, `MAVEN_HOME` and `PATH` are set for the current user, so a newly opened terminal has
the toolchain already. `env.sh` does the same for a shell started before that was configured; it is
machine-specific and untracked.

## Tests

51 tests, with the weight on the failure cases rather than the happy path:

| Suite | Covers |
|-------|--------|
| `RecordCodecTest` | round-trips, non-ASCII text, bodies past the 64 KiB `writeUTF` ceiling, unknown record types |
| `LogSegmentTest` | framing, torn-tail truncation, zero-filled tails, mid-segment corruption, foreign files |
| `QueueManagerTest` | put/get/acknowledge, priority and FIFO ordering, transaction visibility, expiry |
| `RecoveryTest` | every test kills the broker with `stopAbruptly()` — no clean shutdown, nothing forced on the way out |
| `RedeliveryTest` | lapsed leases, acknowledgement after a lapse, poison messages, dead-letter atomicity across a crash |

`RecoveryTest` is the suite that matters. A clean `close()` rolls transactions back and forces the
log, so reopening after one proves very little; reopening after a kill proves the guarantee.

## Roadmap

Milestones 1 and 2 are complete. In dependency order:

3. **Client library.** A Java client over the protocol — connection handling, reconnection,
   pipelining — then a JMS 3.0 provider on top of it, which is what gets INFYMQ into existing
   enterprise applications. The only client today is the blocking one in the server's tests.
4. **Security.** TLS, authentication, and per-queue authorization. Needed before the broker is bound
   anywhere but loopback, and the reason the default bind is what it is.
5. **Operations.** Admin CLI and a control-plane API over the queue statistics already collected;
   log pruning once every message in a segment has been acknowledged.
6. **Availability.** Replication and failover. This is the largest piece and is why the log was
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
