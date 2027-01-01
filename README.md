# RelayMQ

A durable, transactional message queuing broker.

Through **milestone 40** it has a durable core, a binary wire protocol with a Netty listener, a Java
client, a Jakarta Messaging 3.1 provider — so an existing JMS application can be pointed at it
without being rewritten — TLS, authentication and per-queue authorization, an operations layer (an
administration CLI, a control plane, and log pruning that bounds the data directory), single-leader
replication, **automatic failover** — a cluster of brokers elects its own leader by consensus, and
elects another when that one dies — **group commit**, which took durable writes from a few hundred a
second to several thousand by letting concurrent producers share one disk flush, and **AMQP 1.0**
with **transactions** and **link recovery in both directions**, so clients nobody here wrote can use
it, commit through it, resend a message after a failure without creating a second one, and — a
consumer that asks — reconnect to find its own unfinished deliveries waiting rather than handed to
somebody else. A returned delivery is counted against the consumer that returned it only when that
consumer said it failed, so a dropped prefetch no longer walks a thousand untouched messages towards
a dead letter queue. A persistent message's body lives in the log rather than in the heap, so a
backlog is bounded by the disk and not by the broker's memory: 192 MiB of messages go through a
64 MiB heap, and a broker restarting over that backlog reads none of it. A put holds no broker
thread while its record is forced, so the number of writes at the disk at once is the number of
clients writing rather than the size of the thread pool: on four threads, a pool that carried
1,700 puts a second when each one waited carries over 100,000 when none of them does. Explicit
promotion is still there for the deployments that want a fencing agent to decide instead. A cluster
changes its own membership while it serves, through joint consensus, and brings a replica that has
fallen behind the leader's pruned log back by **reseeding** it — a pruned log already being a
snapshot and a tail. It reports itself over **Prometheus**, and a message property carries its
**type** on the wire and in the log, which is what lets a consumer ask for only the messages it
wants with a JMS **message selector**. It also carries **topics and publish/subscribe** — a
hierarchical topic tree with wildcard subscriptions, and durable subscriptions that accumulate while
nobody is listening — built so that a subscription *is* a queue and therefore inherits every
guarantee above it rather than restating any of them. All of it can be driven from a **JSON
administration API and a console** that ship inside the jar — the console being a client of that API
with no privileges of its own, so that a purge from a browser is the same purge the CLI performs,
refused by the same policy and written to the same audit log. It takes part in **distributed
transactions**: a branch it has answered "prepared" for stays held through a dropped connection, a
restart and a promotion alike, until a transaction manager or an operator says which way it went.
It has **limits**: a queue that will hold only so many messages, a floor of free disk below which it
takes no new ones while still accepting the acknowledgements that free it, and a ceiling on
connected clients that an administrator and a replica are let in past — each a refusal a client can
tell from a fault and wait out, rather than a broker that is found to have had no limit by reaching
one.
It can be **upgraded in place**: a release opens the data directory an earlier one left, reads the
older log where it lies and migrates nothing, and an older release handed a newer directory refuses
it untouched and says which release to start instead — held to that by fixtures the released brokers
wrote themselves. Clients and brokers of different releases **agree a protocol version** when they
connect, so an upgrade can be taken one broker at a time under load, and its clients whenever suits
them.
Its clients **follow the leader**: given every broker of a cluster they use the one that leads, and
move when it closes, refuses or falls silent.
It **runs as a service** on Linux and on Windows, and keeps its settings in a file.
It takes up a **renewed certificate** while it serves, on every port.
What a consumer could not handle is **sent back from the dead letter queue** to where it came from,
in one transaction a message, once whatever was wrong has been put right.
It is not wire-compatible with IBM MQ and does not try to be.

## What it guarantees today

- **Assured delivery.** A persistent message that `put` returned normally for is on stable storage.
  It survives `kill -9` and it survives power loss.
- **At-least-once delivery.** A message is delivered until a consumer acknowledges it. A consumer
  that dies holding one loses its lease, and the message is offered to somebody else.
- **Atomic transactions.** The puts and acknowledgements in a transaction take effect together or
  not at all, across a crash as well as in normal running.
- **Bounded poison messages, without blaming the innocent.** A message that repeatedly fails is
  moved to a dead letter queue rather than retried forever, and its backout count is not reset by a
  restart. Only a consumer *reporting* a failure advances that count: a delivery that simply came
  back — a dropped connection, a lease that ran out — advances a separate count against a much
  larger limit, because the broker cannot tell such a delivery from one that was never read, and a
  client's prefetch means most of them were not. See
  [What a returned delivery counts](#what-a-returned-delivery-counts).
- **A publication reaches every subscription or none of them.** One publication is one log record,
  whatever its fan-out, so a crash cannot leave a message on three subscriptions out of five. A
  durable subscription keeps accumulating while its subscriber is away, across restarts.
- **A consumer takes only the messages it asked for.** A message selector is evaluated by the
  broker, and a message it does not match is left on the queue, untouched, for a consumer that wants
  it. Among the messages a selector does match, priority and arrival order hold exactly as they
  otherwise would: a selector can skip, but it cannot reorder.
- **A prepared transaction is nobody's to lose.** Once the broker has answered "prepared" for a
  branch of a distributed transaction, only a commit or a rollback naming that branch ends it. A
  dropped connection, a client that never returns, a `kill -9`, a promotion of a replica: none of
  them decides it, and its messages stay held, out of every consumer's reach, until a transaction
  manager or an operator says which way it went. See
  [Distributed transactions](#distributed-transactions).
- **Nothing is permitted that was not granted.** A queue operation is refused unless a policy rule
  covers the caller's role, the queue and the operation. There are no deny rules to reason about and
  no ordering: the answer is yes only if something said yes.
- **A bounded data directory.** The log is pruned of records recovery would no longer read, so disk
  use follows the depth of the queues rather than the total traffic the broker has ever carried.
- **A replica holds what was acknowledged.** With a write concern configured, a `put` or `commit` is
  acknowledged only once the required number of replicas have the record on their own disks. A
  replica's log is byte-identical to its leader's, so promoting one gives a broker that recovers to
  the same state the leader was in.
- **Concurrent clients do not queue behind each other's disk flushes, or behind the thread pool.** A
  durable write is acknowledged only once it is forced, but one force serves every record written
  while it was running. None of the three writes that cost a force — a put, an acknowledgement, the
  commit of a transaction — holds a broker thread while it waits, so the number of writes at the disk
  at once is the number of clients writing rather than the size of the pool. See
  [Throughput](#throughput).
- **A client this project did not write can use it.** The AMQP 1.0 listener is exercised against
  Apache Qpid's JMS client, which was written against the specification by people who have never
  seen this broker. A message sent by that client is stored, readable by the native client and the
  administration CLI, survives a kill, and comes back through AMQP with its property types intact.
  That client can also **commit**: a transaction it declared and discharged is the same transaction
  the native protocol uses, and the same guarantee — 300 messages committed over AMQP and 100 left
  uncommitted, then the broker killed, recovers as 300. See [AMQP 1.0](#amqp-10).
- **A producer's resend is not a second message.** On a link that asked for it, a sender names each
  delivery, and the broker remembers what it took under that name until the sender gives the name
  up. A producer whose acknowledgement never arrived can therefore resend without having to choose
  between a duplicate and a loss. The memory is in the log, so it survives the broker's own death,
  which is the failure that leaves a producer least able to tell what happened. See
  [Link recovery](#link-recovery-which-is-how-a-resend-stops-being-a-duplicate).
- **A consumer that asks to be waited for is waited for.** A consumer whose connection drops
  normally has its unfinished deliveries put back on the queue, where another consumer repeats the
  work. A consumer that asked — the source's `expiry-policy` is `never` — instead has them kept for
  it, out of everybody's reach, and reattaching the same link within the granted hold hands them
  back under the same delivery tags. The hold is bounded and is echoed back at attach, so the client
  is told what it actually got. Deliberately not durable; the reasoning is in
  [The consuming direction](#the-consuming-direction-a-consumer-that-asks-to-be-waited-for).
- **An acknowledged write survives the loss of the leader.** In a cluster, a write is acknowledged
  only once a majority holds it, and only a broker holding everything a majority holds can be
  elected. The two rules together mean the new leader has every record the old one acknowledged —
  no operator and no fencing agent in the path.

It is at-least-once rather than exactly-once on purpose. A consumer can die between doing its work
and acknowledging it, and no broker can tell that apart from dying before doing the work. Consumers
needing exactly-once deduplicate on `Message.id()`, which is stable across redeliveries.

## Design

```
  application                                any AMQP 1.0 client
       |                                     (qpid-jms, proton, ...)
  jakarta.jms interfaces      relaymq-jms              |
  Connection / Session / Producer / Consumer          |
       |                                              |
  RelayMqClient / ClientTransaction    relaymq-client    |
  reconnection, correlation, session epoch            |
  SslContext: trust, hostname verification            |
       |                                              |
      TLS over TCP  : 7999                 TLS over TCP  : 5672
       v                                              v
   ----------------------------------------------------------------
                   RelayMqServer                       relaymq-server
                   acceptors / IO / broker pools
                   SslHandler first in both pipelines
   ----------------------------------------------------------------
       |                                              |
  CommandFrameDecoder   FrameCodec    AmqpFrameDecoder   AmqpCodec
  BrokerChannelHandler  Command/      AmqpConnection     performatives
       |                Response/     sessions, links,   SASL, message
       |                Credentials   credit             sections
       |                                |                      |
       |              relaymq-protocol   |            relaymq-amqp
       |                                |
  CommandHandler + Session        AmqpMessageMapping
  (principal)                     projection or encoded bytes
       |                                |
       +---------------+----------------+
                       |
          Authenticator + AccessPolicy          server.security
          PBKDF2 user file, role rules          one gate, both ports
                       |
                       v
                  QueueManager                         relaymq-core
         (one lock, log-before-apply, recovery)
              |              |             |
     MessageQueue     TransactionManager   WriteAheadLog
  ready set + leases     open txns          segments
                                               |
                                           LogSegment
                                    framing, CRC32C, torn tails

   ----------------------------------------------------------------
   PropertyValue   Selector   TopicFilter   Xid           relaymq-api
   the value types every module but relaymq-amqp shares
   ----------------------------------------------------------------
```

Seven modules, in dependency order. `relaymq-api` depends on nothing and holds the vocabulary the
others share: a typed property value, a selector, a topic filter, the name of a transaction branch.
They sit below the core because the log, the wire and both clients all have to mean the same thing
by them. `relaymq-core` knows nothing of the network; `relaymq-protocol` and `relaymq-amqp` know
nothing of the broker — each is a codec and nothing else, depending on Netty's buffers and, for the
native protocol, on those shared types — `relaymq-server` joins them, `relaymq-client` speaks the
native protocol, and `relaymq-jms` maps Jakarta Messaging onto the client. Each depends only on the
ones above it.

`relaymq-amqp` holds no listener on purpose. A protocol module that knew how to serve itself would be
a protocol module that depended on the broker, and the broker already depends on it.

**Everything durable is written and forced before it is visible.** In-memory state is never ahead
of disk. Disk ahead of memory is fine and is exactly what recovery resolves.

### A property carries its type

A message property is a name and a typed value: a boolean, one of four signed integer widths, one of
two floating point widths, or a string. The type travels with the value — in the protocol, and in the
log record.

Properties were text here for twenty-nine milestones, and nothing was lost by it while only the two
ends read them. A producer wrote `retries=3` and a consumer read it back; the JMS layer converted on
the way in and parsed on the way out, and the conversion table in the specification was satisfied
well enough that no test could tell.

Message selectors ended that, because a selector is evaluated **by the broker**, against a message
whose producer is long gone, and the answer depends on the type. The specification's own worked
example is this:

```java
message.setStringProperty("NumberOfOrders", "2");   // selector "NumberOfOrders > 1" is FALSE
message.setIntProperty("NumberOfOrders", 2);        // selector "NumberOfOrders > 1" is TRUE
```

Drop the type and those two messages are identical, so there is no answer a broker can give that is
right for both. A string is not a number however numeric it looks — that is the whole of it.

**One record per type, not a tag beside a string.** `PropertyValue` is a sealed interface with eight
records, and an `IntValue` holds an `int`. The alternative — a type code and the text — permits
values that cannot exist, an `INT` whose text is `oops`, and would make every reader re-parse and
re-handle the failure. Here a decoded property is correct by construction and the selector evaluator
parses nothing.

**Values go down in their natural width**, one byte for a boolean and eight for a long, rather than
as text. For the two floating point types that is also the only exact encoding.

**The type codes are the format** and are never renumbered. Several of these types are the same
width, so a renumbering would read old logs as the wrong type *silently*; `PropertyTypeTest` pins
each code so that moving one is a failing build.

This was done now because nothing is released. A property's type belongs in the format the way its
name does, and putting it there costs a couple of days today against a migration after the first
customer. The WAL magic had already changed in the rename, so a data directory written before either
change does not open regardless.

#### What it changed above the format

- **JMS implements the conversion table properly.** An `int` reads back as an `int`, a `long`, a
  `float`, a `double` or a `String`, and not as a `short` or a `boolean`. `getIntProperty` on a
  property set with `setLongProperty` now fails, as it must — which was not expressible before.
- **AMQP keeps its own types where they correspond.** Eight of AMQP's eighteen application-property
  types are property types too; those are stored as themselves and dropped from the `amqp.types`
  side-table, so a selector can ask `retries > 2` of a message an AMQP sender produced. The other ten
  — symbol, UUID, the unsigned family, timestamp, binary, character — have no counterpart and keep
  their AMQP code, because storing a symbol as a string would hand a receiver the wrong type, and the
  projection's rule is byte for byte or not at all.
- **A property typed by a JMS or native producer reaches an AMQP receiver typed**, which it never
  did before.
- **The dead letter annotations are typed**, so `RELAYMQ_RedeliveryCount` is a number. Selecting on
  it is exactly what a dead letter queue is for.

### On-disk format

```
segment   magic "RELAYMQ\0" (8) | formatVersion (4) | baseSequence (8)
frame     payloadLength (4) | crc32c (4) | type + payload (payloadLength)
```

The checksum covers the type and payload, so a damaged length prefix is caught by a bounds check
and a damaged payload by the checksum.

The format version is per segment and says which release's records the segment may hold. A broker
reads every version back to the oldest it supports, in place, and writes only its own; an older
broker refuses a newer segment at the header. It is raised for any change to what is written, and
what that buys is under [Upgrading](#upgrading). Version 1 is what 0.1.0 wrote and what is written
today.

### Torn tails versus corruption

These are different failures and are treated differently.

- A **torn tail** — a partial final frame, left by a process killed mid-append — is truncated back
  to the last intact record. That is precisely the point the caller was last told was durable.
- **Corruption elsewhere** — a bad checksum with valid log behind it — stops the broker. Guessing
  at the contents of a damaged log is not an acceptable way to serve a queue.

They are told apart by position: a frame that fails with no bytes after it was interrupted, while
one with further valid records behind it was damaged after being written.

### A write the disk refuses

The first write or force that fails is the last thing this log does. Everything after it is refused
until the broker is restarted: a put, an acknowledgement, a commit, a roll to the next segment, a
force of what is already in the buffer. Reading still works, and what had been forced is safe, which
under `--sync always` is everything that had been confirmed.

It has to be that blunt because of what a failed write leaves behind. An append takes its place in the
segment before the bytes are written, so when the write fails the place is there and the bytes are
not. Through 0.2.0 the producer was told, and the broker carried on: the next record went in after the
gap, was forced, and was acknowledged. At the next start recovery met the gap, took it for the write a
crash had interrupted, and cut the log off there, exactly as [above](#torn-tails-versus-corruption).
Five messages, one refused, five more: ten acknowledged and five found. A failed `fsync` is worse for
being quieter, because an operating system may discard the pages it could not write and report the next
one as a success. Trying again is the one response that is certain to look as if it had worked.

Stopping is not quite enough by itself, for the same reason. The records of a failed `fsync` can
still be read, so a restart would find them, call them safe, and add to them, and a power cut could
then take them out from under everything acknowledged since. Forcing them first is no answer, since to
a system that has given up on those pages there is nothing left to force. So recovery writes the last
segment out again over itself, the same bytes in the same places, and forces that, before it calls
anything in it durable. It is one segment, 64 MiB as a rule, once per start. The same step covers a
process that was killed with records the operating system had and the disk did not. What it writes has
to be what recovery read, and is checked: such a page is shown from memory, memory can be taken back,
and then a second reading finds the disk's older bytes.

And a log that has failed is cut back, as it closes, to the last record a force had covered (only
under `--sync always`; under the other two those records may have been acknowledged on the
understanding that a power cut can lose them). Nobody was told that they were safe, and left there
they could stop the next start. A force that fails may have put down the end of a batch and not the
middle, and a bad record with good ones behind it is taken for damage.

So the broker stops. `bin/relaymq` says what failed and exits with status 3, which lets whatever
supervises it start it again, and starting it is the repair: recovery cuts off a write nobody was told
had succeeded. In a cluster it also lets the others elect. A leader that stayed up refusing every write
would have gone on answering its followers, and none of them would have stood in its place. A program
that embeds the broker is told through `QueueManager.onLogFailure` and decides for itself.

A review of the first version of this found two ways round it. A consumer fetching an old message's
body empties the log's buffer on its way to the file, on its own thread, and a force that came along
just then found nothing to write, forced a file that did not have the newest records yet, and
confirmed them. If the consumer's write went on to fail they were gone. Emptying the buffer and
writing it out are now one step to everybody else. That race needs a power cut or a failing disk to
cost anything and has been there since the log had a buffer. The other was that only an
`IOException` counted as a failure, and running out of memory half way through a write leaves the
same gap.

A follower is stopped by it too. Asking a leader for the next record says that this broker holds the
one before, and the leader acknowledges writes on the strength of that, so a follower whose disk
refused a batch asks for nothing more. Nor does it stand for election.

Either half was tried alone, and neither is enough. Cutting back does nothing for a broker that was
killed before it could. Writing again cannot help a log that recovery has refused to read. What is not
covered is both at once: a broker killed outright after a failed `fsync` that lost the middle of a
batch and kept the end. That start is refused as damaged, with nothing confirmed missing.

The status of a refused start is 2, and a person has to put it right, but not when what refused it was
the disk failing a write as the log was recovered. That is 3 again, since the next start may work.

### Recovery

Replay is a pure function of the log. Records carrying a transaction id are buffered until their
fate is known; a commit record applies them and a rollback discards them. Anything still buffered
when the log ends belonged to a transaction that was open when the broker stopped, and is
discarded — no commit record means the client was never told it committed.

Unless a prepare record says otherwise. That one record is the only one in this log whose absence and
whose presence both mean something durable: a transaction it names is rebuilt rather than discarded,
and goes back into doubt holding everything it held. See
[Distributed transactions](#distributed-transactions).

Leases are deliberately **not** logged. A delivery attempt is not durable state, and logging one
would double the write cost of every message for no guarantee gained. A message that was in flight
at the moment of a crash simply returns to the ready set.

#### One broker to a directory

Opening a directory is not only reading it: recovery cuts off a torn final frame and writes the last
segment again, and a frame another broker is part-way through writing looks torn. All of that happens
before a port is bound, so a second broker started by mistake on the same directory used to do its
damage first and be refused its port afterwards. `DataDirectoryLock` is taken before the log or the
consensus file is recovered, and held until both are closed.

It is the operating system's lock on an empty file named `lock`, and the file itself says nothing by
being there. A process that is killed gives the lock up, so there is nothing to clean up after a
crash; and the file is never deleted, because between one broker's delete and another's create two
could each hold a lock on a file of that name. Where a file system has no locks to give, that is
logged and the broker starts, as it always did there. The file is not part of the log format, whose
version it did not raise: no release reads it, and one from before it is neither kept out nor keeps
anybody out. A directory refused for a newer log format is left without one, as it was found.

Two things about file locks shaped it. On Linux the lock belongs to the process, and closing *any*
channel on the file gives it up, so what this process holds is written down and asked first, and a
second attempt from inside it never opens the file. It is written down among the system properties,
because a static field belongs to a class loader and two applications in one container have one each;
and under the file system's own number for the directory, which a symbolic link and a second mount
both lead to. A number is given out again once its directory is deleted, so an entry whose path leads
nowhere any more counts for nothing.

On Windows a locked range cannot be read by anybody else, and with the whole file locked `cp` of a
running broker's directory stopped there; what is locked is one byte far past the end of it. Windows
has no such number to give for a directory, and there its path does, since closing a channel on
Windows gives up that channel's lock alone. The first version used the real path. Windows works that
out by listing every directory on the way down, and a broker with rights to its own directory and to
none above it no longer started.

### Durability knob

`SyncPolicy` is the one place durability trades against throughput, so it is explicit rather than a
buried default:

| Policy     | Survives process kill | Survives power loss | Use |
|------------|----------------------|---------------------|-----|
| `ALWAYS`   | yes                  | yes                 | assured delivery; the only policy that honours the guarantee above |
| `INTERVAL` | yes                  | bounded loss        | where producers can replay |
| `NEVER`    | yes                  | no                  | tests and non-persistent queues |

### The log is the message store

A persistent message's body is written to the log before the queue ever sees it. Holding it in the
queue as well is storing it twice and bounding the broker by its heap for the privilege, so the queue
does not: an enqueued persistent message carries a `Location` — segment, offset, length — and no
body at all.

```
Put ─► log record ─────────────────────────────► segment file, on disk
         │                                            ▲
         └─► queue entry { id, priority, …, Location }┘  read on delivery
                            ▲
                            └─ BodyCache: id → bytes, bounded, LRU, pure accelerator
```

Three properties make that safe:

- **A locator stays valid for as long as the record does.** Pruning drops whole segments and
  `truncateFromSequence` only cuts a tail, so a surviving record never moves. The one way to
  invalidate a locator is to delete its segment, and `putSequence` already pins the segment of every
  message the broker still owes somebody — that pin existed for claimed deliveries before this
  milestone needed it.
- **The segment is named in the locator, not looked up.** Mapping a sequence to a segment means
  looking through the log's segments, and doing it under the lock every append takes.
- **The cache is never load-bearing.** `BodyCache` is a bounded access-ordered map in front of the
  log, holding 64 MiB by default — `--body-cache MB` sets it, and `--body-cache 0` switches it off —
  and refusing any body larger than an eighth of whatever that budget is. Run it at zero and the
  broker is slower and just as safe. A message is forgotten from it at exactly the
  point its pin is dropped, which is one method — nothing else counts bytes, because a byte counter
  threaded through every queue mutation is the thing that drifts.

Every body read back is checked against the frame's CRC32C and against the record's own message id
before it is handed out. Recovery reads each frame once at startup; delivery is where bit rot in a
long-lived segment would otherwise arrive at a consumer unnoticed. The id check is the stricter of
the two — it asks whether this offset really names the record the caller thinks it does — and it
costs a comparison.

The read happens **outside** the broker lock. The message is already in flight by then, so nothing
else can take it and its segment cannot be pruned; the alternative is a disk read holding the lock
that every other operation wants.

What this does not do: properties are still held in memory, and a non-persistent queue still holds
its own bodies — there is nowhere to page them to, which is what non-persistent means.

#### Measured, not asserted

A unit test can prove the bodies are not in the queue. It cannot prove the broker survives a backlog
that does not fit, because a test runs in whatever heap the build gives it. So the measurement is a
separate process with the heap set deliberately too small: 1,536 messages of 128 KiB — **192 MiB of
bodies in a 64 MiB heap**, with a 16 MiB cache.

```
HEAP 64 MiB, BODIES 192 MiB (1536 x 128 KiB)
  put 250, heap in use 30 MiB, depth 250
  put 750, heap in use 36 MiB, depth 750
  put 1250, heap in use 40 MiB, depth 1250
  put 1536, heap in use 43 MiB
PUT     1536 messages in 1039 ms, cache evictions=1408
DRAINED 1536 messages in 1028 ms, every body byte-identical
CACHE   hits=127, misses=1409
QUEUE   depth=0, totalEnqueued=1536, totalAcknowledged=1536
```

Heap in use never passes 46 MiB against 192 MiB of messages, and every body comes back byte for byte.
The cache statistics are the part worth reading: 1,408 evictions during the puts, because 16 MiB of
cache cannot hold 192 MiB of backlog, and then **127 hits against 1,409 misses** on the drain. A
backlog is the case the cache is worst at by construction — it holds the newest bodies and a queue
drains oldest first — so almost every delivery went to the disk for its body. That is the design
working, not failing: the pathological case pays a read, and the ordinary case
(`theOrdinaryCaseStaysInMemory`) pays nothing.

The second half is a restart, which is where the old behaviour was worst: recovery used to read
every body into the heap to rebuild the queue.

```
RECOVERED depth 1536, heap in use 29 MiB, cache bytes=0, count=0
DRAINED   1536 messages in 1060 ms, every body byte-identical
CACHE     hits=0, misses=1536
```

A broker that reopens over a 192 MiB backlog uses 29 MiB doing it, and the cache is **empty** —
recovery rebuilt 1,536 queue entries without reading a single body. All 1,536 were then read on
demand, each verified against its frame's checksum, each byte-identical.

### Writes that do not wait

Five commands cost a disk force: a put, an acknowledgement, a consumer's rejection, the commit of a
transaction and its rollback. Each is
the same three steps — append the record under the lock, force it, apply the change in memory under
the lock again. The force is the slow one, and until milestone 17 the calling thread sat through it.
That put a hard ceiling on the broker — a pool of sixteen threads could have sixteen writes at the
disk and no more, however many clients were connected — and the ceiling had nothing to do with the
disk's capacity.

So the middle step no longer owns a thread:

```
broker thread                 committer thread            broker thread
─────────────                 ────────────────            ─────────────
append under lock
register for sequence N  ─────►
return the thread               force()
                                every waiter below
                                the forced mark ────────►  apply under lock
                                                           answer the client
```

`putAsync`, `acknowledgeAsync`, `negativeAcknowledgeAsync`, `commitAsync` and `rollbackAsync` each do
the first step and register with
`WriteAheadLog.awaitDurable`, which calls back when a force has covered the record. Nothing about
any of the three guarantees moves. A message becomes visible to consumers only once its record is
durable; a message leaves memory only once the record acknowledging it is durable; and a
transaction's puts and acknowledgements all take effect at the instant its commit record is durable,
together. Same lines, same order, crossed by a different thread.

Those lines are not interchangeable, and the acknowledgement's is the one worth stating plainly,
because it runs the other way round from the put's. A put must not become visible *before* its
record is down; an acknowledgement must not drop the message *before* its record is down. Reverse
either and a crash in the window loses work: the put's reverse invents a message, the
acknowledgement's redelivers one a consumer has already dealt with.

Five things make that work:

- **Somebody has to force.** A registered waiter has no thread at the disk by definition, so if every
  producer registered and returned there would be nobody left to call `fsync`. One thread —
  `relaymq-wal-commit` — does it, and it calls the same `syncThrough` a blocking producer calls rather
  than forcing directly, so there is exactly one piece of code deciding when and what to force. A
  blocking put and the committer serialise through the same monitor: whichever arrives first forces,
  and the other finds the work done. Both paths therefore still work — which is what let the AMQP
  listener keep blocking for two milestones after the native one stopped, and what still lets the
  two writes AMQP has not converted block beside the five that do not.
- **It is stopped by a flag, never by an interrupt.** A Java `FileChannel` is interruptible, so
  interrupting a thread inside a force closes the log's channel for good. `close` clears a flag,
  notifies, and joins with a bound.
- **The released set is a strict inequality.** A force makes durable everything appended *before it
  started*; a record appended while it runs is not covered. So the waiters it may release are those
  **strictly below** the mark, and releasing the one *at* it would tell a producer its bytes were on
  the disk while they were still in a buffer. That is one comparison, it is silent when wrong, and
  `DurabilityWaitTest` is there for it.
- **Nobody raises the mark while a force is under way.** A force first takes what is in the buffer
  and then writes it out, so for a moment the records are in neither the buffer nor the file. A
  replica's fetch makes the log durable before it reads it, and in 0.1.0 and 0.1.1 it did so without
  waiting: it found the buffer empty, forced a file that did not have the records yet, and moved the
  mark past them. A producer asking just then was told its message was safe. It takes a power cut in
  that moment to lose the message, which is why nobody would ever have found it by losing one. A
  fetch now forces by the same route as everybody else, and forces nothing if there is nothing to
  force.
- **Already-durable means no hand-off at all.** Under load one force covers many records, so by the
  time a producer asks, its record is usually already down. That case applies inline on the calling
  thread and never touches the committer — which is also why the policies that do not force on the
  write path, `INTERVAL` and `NEVER`, behave exactly as they did.

The rollback is the odd one of the four, and was converted last for a reason worth recording: its
force is not paying for the thing the record is named after. **The abort record needs no force at
all.** Replay buffers an uncommitted transaction and drops it when it reaches the end of the log, so
a crash that loses the abort record arrives at exactly the state the record would have produced — and
an id is not given out again while the log has a record of it, so nothing later can claim the buffer. (A
replica, which goes on holding it, is [another matter](#a-follower-decides-nothing).) What the force is for is the
*other* records a rollback writes: one per message it hands back, carrying the backout count that
decides when a message is poison. Lose those and a message gets one more attempt than its queue
allows.

Which made the rollback a batching problem before it was a threading one. Each returned message used
to append its redelivery record and force it on the spot, so rolling back a transaction of fifty cost
fifty-one serial `fsync`s — on the caller's thread, one after another. They are now planned in one
pass, appended together, and forced once. That is why `planReturn` and `applyReturn` are split: the
deciding half decides and writes and moves no message, so a force that fails leaves every queue as it
found it, and the applying half moves the queues with nothing left to wait for. The blocking
`rollback` is built from the same two halves and gets the batching too, which is most of the win,
because every caller but the AMQP discharge still uses it.

Widening that window opened one race that had not existed before, and it is the kind that is silent:
a lease can lapse between a rollback deciding to hand a message back and the apply doing it, so
housekeeping puts the message back first and the apply would put it back *again*. `applyReturn` only
requeues a message it actually took out of the in-flight set; the already-written record is harmless,
because a redelivery record only advances a count.

That reasoning holds for a message on its way *back*. It does not hold for one that is leaving, and
until 0.3.2 nobody had asked. A message at its redelivery limit is moved to the dead letter queue: an
acknowledgement, a put and a commit, in one transaction of the broker's own. If the lease ran out
while those were at the disk, housekeeping moved it as well. So did a rollback that found the message
in its transaction twice, because a client had acknowledged it twice, and that one needed no timing at
all. The log then said twice that one message had been put on one queue. The second could not be
applied, so the rollback failed and its transaction stayed open. Replay refused the same record for
the same reason, and **the broker did not start again**.

So an end that is in the log and not yet applied is now something a queue knows about
(`MessageQueue.markEnding`). The message is still there and still counted, but its lease no longer runs
out, and whatever asks to settle it, return it, hold it or reserve it is told it is too late. That
goes for acknowledgements and commits too: a lease that ran out behind one of those had the message
delivered again for nothing. A transaction holds each acknowledgement once. Replay keeps the first of
two such puts and says so, because logs that have them exist.

A commit marks what it acknowledges in the same way, and first takes back a message whose lease has
already run out, which would otherwise be handed to somebody else while the record that ends it is
being written. A transaction whose outcome is in the log takes no second one, and a broker that stops
leading at that moment leaves it to its own apply rather than rolling it back.

One more thing depended on it. A message keeps its id when it is dead-lettered, and the pin that keeps
its record from being pruned goes by id. An acknowledgement that arrived late, from a transaction that
still held the message, found nothing to remove and took the pin with it. The dead-lettered copy was
then one prune from losing its record. An acknowledgement now unpins only what it removed, and a prune
waits for a move whose records are down and not yet applied, since nothing pins the message until then.

Looking there turned up three more. An operation that waits for the log to be applied — a purge, a
delete — gives up the lock to do it, and now asks again afterwards whether this broker still leads,
since what it writes next would stand in the new leader's place. A message past its limit whose body
cannot be read back is left on its queue with an error in the log, where it used to stop the
housekeeping of every queue. And a new leader gave out ids starting after the last message it had
*queued*: one held by a prepared transaction was not counted, so the next message could be given its
id, and one of the two was lost at the commit. It now counts those too.
`ReturnedOnceTest` covers it, and `ReplicationTest` the ids.

Once the return path was planned and applied in two halves, the housekeeping sweep could have the
same treatment, and it was the last caller paying per message. A sweep does two jobs on every queue
-- drop the messages whose time to live has run out, hand back the leases that have lapsed -- and
each one used to write its record and force it on the spot, so a tick that reclaimed fifty leases
across ten queues cost fifty forces in sequence. `planSweep` now walks a queue and returns what it
decided without touching the clock twice or the queues at all, `runHousekeeping` plans **every**
queue against one reading of the clock, forces once for the whole tick, and then applies; `get` uses
the same pair for the one queue it is about to read. A sweep of ten queues costs one force, and a
tick that found nothing to do costs none, because it never asks the log for anything.

Nothing was waiting on the housekeeping thread, so this is not a latency win and there is no
benchmark row for it: the number that matters is the force count, and `SweepBatchingTest` asserts it
directly rather than inferring it from a throughput figure, which milestone 20 showed is too noisy to
carry a batching claim. What it buys is that a broker with many queues of short-lived messages stops
spending its housekeeping tick in `fsync` while holding each queue's lock in turn.

The teardown paths are the same messages from the other end, and they are the worse half. A sweep
reclaims the leases of a consumer that went away quietly; a teardown is the broker *noticing* — a
dropped socket, a detached link, a hold running out — and handing back everything that consumer was
holding at once. How much that is, is the client's decision and not the broker's: a consumer holds
as many messages as its prefetch allows, and Qpid's JMS client asks for a thousand by default. One
record and one force per message made a client's disconnect into a thousand sequential `fsync`s,
taken under the queue manager's lock with every other operation on the broker waiting behind them.
So `abandonAll` takes the whole set, plans it, forces once and applies it, and the four callers that
used to loop — a native session disconnecting, an AMQP link releasing, a closing detach giving up a
suspension, and the sweep of holds that ran out — each hand it one batch.

It takes the set rather than returning them one at a time for a reason beyond the force count, and
it is the one thing that makes the batch more than a loop with the `fsync` hoisted out of it. A
teardown hands back deliveries the broker may no longer have: a queue deleted under a leaseholder,
or a lease that lapsed a moment before the socket dropped. Each of those used to be one caught
exception per message, logged and stepped over. Inside a batch, letting one through would throw away
every other message in the same teardown — so `abandonAll` skips what it cannot find and says how
many it actually handed back, and it is the only method in the queue manager that does not refuse
what it was asked about. What it still cannot survive is an unwritable log, and there the order of
the two halves is the whole guarantee: the records are appended and forced before any queue moves,
so a force that throws leaves every message where it was.

A fifth thing applies only to the two writes a *session* has bookkeeping for:

- **The session's records move before the wait, not in the continuation.** An acknowledgement takes
  a lease off the connection that held it; a commit takes the transaction off it. Both happen on the
  calling thread, the moment the queue manager has decided, and before anything waits for a disk —
  which is why `acknowledgeAsync` hands back its answer and its wait as two separate things rather
  than one future. Deferring either into the continuation opens a window a client can reach into: a
  `Release` pipelined behind an acknowledgement would be allowed to hand back a message whose
  acknowledgement was already on the disk, and a `Put` pipelined behind a commit would join a
  transaction whose outcome was already written — and then be applied along with it, without a force
  of its own. Both are in `ConsumeConcurrencyTest`, and both were confirmed by making the change and
  watching them fail.

The cost is two thread hand-offs on the critical path of a single write, and at one write in flight
that makes each of the three slower than it was. The measurements are in [Throughput](#throughput),
including those rows.

### Whose delivery it is

A message is leased to a consumer, and if the lease runs out it goes to another. The first one may not
have noticed. It finishes, and says so, and until 0.3.2 the broker looked for the message, found it in
flight, and applied that to the delivery the *second* consumer had. An acknowledgement took away a
message somebody was still working on, and if they then failed there was nothing left to try again. A
rejection or a release put it back on the queue and gave it to a third.

The queue manager knew that a message was in flight and not whose flight it was in, on purpose, since a
session is not a thing it should know about. Each listener was left to remember what it had handed out.
That memory was of message ids, and an id is the same in both deliveries.

So a delivery now has a number (`QueueManager.Leased`), and whatever settles, returns or holds a message
names the delivery it is about. The queue compares it with the one that is out. It still knows nothing
of sessions. The numbers are in memory only, like leases: a restart ends every lease there is, and so
does cutting the log back to what a new leader has.

What a late answer is worth depends on what it would do:

- **Outside a transaction, nothing.** The message is on its way to somebody else, or with them. The
  consumer is told, because it believes that something is finished which is about to be done again.
- **In a transaction, it counts if nobody has been given the message since.** What this consumer did is
  then the only time it was done, and refusing it would undo everything else in the transaction to do
  the same work twice. It is leased again until the commit. (Of what an AMQP client was sent on links it has
  since closed, a session knows the latest 4,096 messages. An older one is always too late.)
- **A transaction cannot be prepared** once a message it acknowledged is with somebody else. To prepare
  is to promise that a commit will work, and that message is no longer there to promise.

A delivery that is given back, by a rejection or a rollback, is over as soon as that is in the log and not
when it has been applied. The message is still out under its lease while the record is forced, and a
consumer that did not wait could accept it in its next transaction. It was then taken out of that one and
given to somebody else, and the transaction committed all the same. The lease is given a new number as the
return is logged, which nobody has been told, and its deadline is left as it was.

An AMQP client needs one thing more. A consumer slower than its prefetch has leases run out on messages
it has not got to, and is sent them again down the same link, behind the first ones. What it then says
about the first delivery is held good for the second (`takeLatest`). It has dealt with the message, and
nobody else has it. Compared strictly, each answer would be late, and the queue would go round until
every message in it was thrown out as abandoned. That is for an acceptance or a rejection. A release says
it has *not* dealt with the message, so a copy further down is left for it.

The client still has the second delivery and will get to it. The first version of this forgot it there and
then, so when a client did the work again in another transaction and accepted that delivery, nothing was
found, nothing was said, and the transaction committed: the shipment went out twice. It is kept until the
client settles it, and the link remembers what was said of the first (`Verdict`). The same answer to both
is one answer. While the transaction that has the message is open, whatever else is said of the later one
is too late, and that goes for another transaction and for a release as well: the later delivery is the
lease that transaction holds the message by, and giving it back would take the message out of it.

What is still not told apart is in [Known limits](#known-limits).

## Wire protocol

A framed, versioned binary protocol of RelayMQ's own. Own protocol first so the format is ours to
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

The version is **14**. This release also speaks **13**, which is what 0.2.0 to 0.3.x speak, and **12**,
which is what 0.1.0 and 0.1.1 do. It is bumped whenever a payload changes shape, not only when a command is added, because a client that
reads a new field as an old one reports numbers that are wrong rather than missing — which is worse
than failing at the handshake. Version 13 has a replica say which log format it can read and which
epoch it is in, has a vote say the same of the format, and tells an operator the oldest version a
broker speaks. It also has a replica say who led the last epoch it holds, and a leader say when the
whole of that epoch has to go. Version 12 added two-phase commit. `Protocol.VERSION` carries the
full history.

| Command | Answer |
|---|---|
| `Connect(oldestVersion, clientId, credentials, newestVersion)` | `Connected(version, sessionId)`, or `Error(UNSUPPORTED_VERSION / AUTHENTICATION_FAILED / TOO_MANY_ATTEMPTS / TLS_REQUIRED / TOO_MANY_CONNECTIONS)` |
| `DefineQueue` | `Ok`, or `Error(QUEUE_EXISTS)` |
| `Put` | `PutAccepted(messageId)`, or `Error(QUEUE_FULL / STORAGE_LOW)` when a [limit](#limits) has been reached |
| `Get(queue, waitMillis)` | `Delivered`, or `NoMessage` once the wait runs out |
| `Ack` / `Nack` / `Release` | `Ok`, or `Error(LEASE_LAPSED)` |
| `BeginTransaction` | `TransactionBegun(txnId)` |
| `CommitTransaction` / `RollbackTransaction` | `Ok` |
| `PrepareTransaction(txnId, xid)` | `Ok`, or `Error(UNKNOWN_TRANSACTION / INVALID_ARGUMENT)` |
| `CommitPrepared(xid)` / `RollbackPrepared(xid)` | `Ok`, or `Error(INVALID_ARGUMENT)` if no such branch is in doubt |
| `PreparedTransactions` | `PreparedTransactions(branches)` |
| `QueueStats` | `Stats` |
| `Ping` | `Pong` |
| `PurgeQueue` / `DeleteQueue` | `Purged(messagesRemoved)` |
| `BrokerInfo` | `BrokerInfo` |
| `PruneLog` | `Pruned(horizon, segmentsRemoved, bytesReclaimed, …)` |
| `ReloadSecurity` | `Ok`, or `Error(INVALID_ARGUMENT)` naming the file and line |
| `FetchRecords(replicaId, fromSequence, lastEpoch, …, logFormat, epoch, lastLeader)` | `Records(epoch, fromSequence, leaderNextSequence, records)`, `LogMismatch(epoch, resumeFromSequence, leaderNextSequence, discardEpoch)`, `Reseed(epoch, baseSequence, …)`, or `Error(NOT_LEADER / LOG_FORMAT_UNSUPPORTED)` |
| `RequestVote(candidateId, epoch, lastSequence, lastEpoch, preVote)` | `Vote(epoch, granted, voterId, reason, logFormat)` |
| `Promote(force)` | `Promoted(epoch, nextSequence)`, or `Error(INVALID_ARGUMENT)` saying why not: how far behind it is, or that its cluster elects |
| `ReplicationStatus` | `Replication(role, state, epoch, lastEpoch, leaderId, votedFor, clusterSize, …, replicas)` |
| `ChangeMembership(add, brokerId, host, port)` | `Membership(succeeded, detail, members, membersLeaving)` — answered when the change is **committed**, and `succeeded: false` with the current membership for every refusal that is about the cluster rather than about the caller |

Rules worth stating:

- **`Connect` comes first, and carries the credentials.** Anything before it is refused with
  `NOT_CONNECTED`. The credentials travel in the first command rather than in a handshake of their
  own, so there is no window in which a connection exists with no identity attached to it.
- **A refused handshake is answered, then dropped, and nothing behind it is looked at.** The client
  is told why — a dropped connection is indistinguishable from a network fault, and a client that
  cannot tell them apart retries forever — and then the connection closes, which makes each guess
  cost a TCP connection and a TLS handshake. Closing was not enough to make that true. A client may
  write its next frame without waiting, and until 0.2.0 the broker acted on what had already
  arrived: two hundred handshakes in one write were two hundred passwords tried, and the right one
  among them was let in. Now the first refusal is the last thing done for that connection. Its
  session ends there and then as well, and not when its socket goes: a message that arrived for a
  `Get` it had left waiting would otherwise be leased to a client that can no longer be answered.
- **The version is agreed in the handshake, and settled before the next frame.** See
  [Agreeing a version](#agreeing-a-version).
- **An answer that cannot be sent is replaced by one that says so.** Under the same correlation id,
  because the caller is waiting for exactly one. It used to get none.
- **A message has to fit in a frame twice more after the one it arrived in**: on its way to a
  consumer and on its way to a replica, and each adds a few bytes of its own. So body, properties,
  destination and the name an AMQP sender gave the delivery may together come to 16 MiB less 4 KiB,
  and the body by itself to 16 MiB less 64 KiB. A message past either is refused, with
  `INVALID_ARGUMENT` or `amqp:link:message-size-exceeded`, instead of being accepted, stored, and
  sent to nobody.
- **A client that does not read its answers is not read from.** Every request has an answer, and one
  that cannot be sent waits in the broker's memory. Until 0.2.0 a client could go on sending without
  reading, before it had even logged in, until there was no memory left.
- **What a client has sent and the broker has not got round to is bounded.** Frames are cut up on one
  thread and acted on by another, which may be checking somebody's password. At most 64 KiB may wait
  for a client that has not logged in, whose frames may be no larger than that either, and 4 MiB for
  one that has; past it the broker stops reading, and the client's socket holds the rest. A client
  that is being hung up on has everything it goes on sending read and thrown away. A connection that
  has not logged in after thirty seconds is closed. All of this holds on both listeners. An AMQP
  client that has logged in may take as long as it likes over its `open`: Qpid's JMS client sends one
  when a connection is first used, and not when it is made.
- **Every queue operation is authorized before the queue is looked up.** `NOT_AUTHORIZED` is
  returned without checking whether the queue exists, so the difference between it and
  `UNKNOWN_QUEUE` cannot be used as a directory of the broker's queues.
- **Transactions belong to a connection.** One client cannot commit, roll back or write to another's
  transaction. An id belonging to another session and an id that never existed are answered
  identically, so transaction ids cannot be probed for.
- **Until it is prepared, and then it belongs to its branch.** A prepared transaction leaves the
  session that prepared it, and its old transaction id stops naming anything — the same answer as for
  a transaction that was never this client's, which is the honest one. See
  [Distributed transactions](#distributed-transactions).
- **A disconnect releases everything except a promise.** Open transactions are rolled back and leased
  messages are returned at once, rather than after every lease has lapsed. A prepared transaction is
  left exactly where it is, holding its messages, because a socket going away is not an outcome.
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
- **A fetch states the epoch of the record below it, and the answer may disagree.** `lastEpoch` is
  what makes the consistency check a check: two logs of the same length can hold different records
  once more than one broker can win a leadership, so length alone cannot establish agreement. A
  leader that disagrees answers `LogMismatch` with the sequence to resume from, rather than shipping
  records that would be filed under the wrong history. See [Epochs](#epochs) for how much it
  discards.
- **Every length is bounds-checked.** Each one is a number a client chose; a declared length longer
  than the frame is refused before anything is allocated for it.
- **From version 13, a payload with bytes left over is refused.** Version 12 ignored them. They are
  what a peer sends that believes in a field this build has never heard of, and it said it was
  speaking a version in which there is no such field.

### Agreeing a version

A `Connect` names a range: the oldest version the client speaks where the only version used to be,
and the newest after everything else. The broker picks the highest that both ends speak, says which
in `Connected`, and both use it from the next frame on.

The odd order is what makes it work with releases that were out before it was thought of. 0.1.0 and
0.1.1 compare the first number with 12 and refuse anything else; they stop reading at the last field
they know. So a new client's `Connect` is, to them, a version 12 `Connect` with something after it
they do not look at, and they answer 12. An old client's has nothing after it, which says 12 and
nothing else. Neither needs a second attempt, and neither had to be changed, which was as well.

Three things follow and are kept by tests:

- **`Connect`, `Connected` and `Error` never change shape.** They are read before a version is
  agreed, or when none can be. Something may be added after what is there. Nothing else about them
  may move.
- **What version 12 looks like is not up to this tree.** `FrameCodec.at(12)` has to write what 0.1.x
  reads. `ReleasedFramesTest` holds it to 97 frames the published 0.1.0 jars encoded.
- **The codec is chosen where the frames are cut up, on the event loop**, and not by the handler
  that answers the `Connect` on another thread. A client that speaks one version has nothing to wait
  for and may write its next frame at once; by the time the handler had run, that frame would have
  been read in the wrong shape.

A client and a broker with no version in common get `UNSUPPORTED_VERSION` and a sentence naming both
ranges and which end to upgrade, and the connection ends. A client that was connected before goes on
trying, because what refuses it today may be put back or upgraded by the next attempt. It logs the
reason once, and every call that gives up waiting for a connection carries it. "Once" goes by what is
wrong and not by the words, since [being told to wait](#guessing-a-password) has the seconds left in it.

There is no setting that holds a broker to an older version. One would be set during an upgrade and
found still set some years later.

### Threading

Queue manager operations block on `fsync`, so the server runs five pools: acceptors, I/O threads
that never touch the broker, broker threads that are allowed to block, AMQP threads that are allowed
to block, and two threads that do nothing but apply writes. Both listener pools pin each channel to
one thread for its lifetime, so a client's commands take effect in the order it sent them.

The last two pools are the scar of a real deadlock, and it is worth being plain about it because it
sat in the broker for two milestones before a test went looking. A purge, a delete and a close each
wait for every appended record to have been applied before they touch anything, and each waits by
blocking the thread it is on. Applies were being scheduled onto the broker pool. So the moment that
pool handed an apply to a thread already waiting that way, the apply waited for the thread and the
thread waited for the apply — certainly on a single-threaded pool, one time in *n* on a pool of *n*.
It is the worst kind of hang: no stack, no timeout, and `@Timeout` cannot break it either, because
the wait swallows interrupts on purpose (a Java `FileChannel` is interruptible, and letting an
interrupt reach one closes the log for good). `AppliesAreNotStarvedTest` is the regression, and it is
written to fail by hanging, because that is the only way it can fail.

The AMQP pool is the same reasoning from the other side. An AMQP connection runs its own applies on
the thread it is pinned to, which is safe only because nothing an AMQP connection does waits for an
apply. A purge does wait, and it arrives on the native listener — so a shared pool would let a purge
block the very thread a transfer's apply was queued on. Separating the listeners is what makes the
AMQP side's "run applies inline" true; `aPurgeBehindAnAmqpTransfer` hangs without it.

None of the three writes that cost a force — a put, an acknowledgement, the commit of a transaction
— blocks its broker thread while its record is forced. Each registers a continuation and gives the
thread back, so the number of writes at the disk at once is the number of clients writing and not the
size of the pool. That was not true of any of them before milestone 17, and it was the single biggest
thing bounding this broker's writes; see [Writes that do not wait](#writes-that-do-not-wait).

What the pool still bounds is the work either side of the disk: taking a command off the wire,
checking it, and changing a queue once the record is durable. None of that waits on anything, so
`--broker-threads` matters far less than it did. It is still four times the core count by default,
because a `Get` can wait on a read.

One consequence is worth naming, because it invalidated an assumption this broker had held since
long polling arrived. A connection is pinned to one broker thread, and that was taken to mean its
`Session` — the leases and open transactions it holds — was touched by one thread and needed no
locking. It never was: a parked `Get` is retried by whichever thread the arriving message woke, and
that thread adds a lease. So `Session` was being written from two threads against plain collections,
and `onDisconnect`, which walks the lease map to hand messages back, could meet a
`ConcurrentModificationException`. It is locked now, and `SessionTest` drives eight threads through
it — a test that fails every run against the unlocked version. The continuations made this visible
rather than causing it.

Since milestone 16 a `Get` can wait on the disk too, when the message's body is no longer cached —
see [The log is the message store](#the-log-is-the-message-store). It is a read of a known offset
and length rather than an `fsync`, so it is far cheaper than a put's wait, and it happens with the
broker lock released; but it is a broker thread blocked on a disk, and on a deep backlog being
drained it happens on nearly every delivery. The pool is the knob for that as well.

That pinning is still why **nothing in the broker may wait by blocking**. A request that blocks its thread
also stalls every other connection pinned to the same one, and the two places that have to wait — a
consumer's long-polling `Get`, and a replica's parked fetch — therefore register a callback and
return the thread. Write concern learned this the expensive way: an earlier version waited for
replicas by blocking the thread handling the `put`, and the first two-broker demo found the bug
within three messages. The put was sitting on the very thread its replica's fetches arrived on, so
the fetch could never be answered, the wait could never be satisfied, and a write that *was*
replicated was reported as not acknowledged. `ReplicationIntegrationTest` now runs a leader with a
single broker thread, where any such wait is a certain deadlock rather than a coin toss.

## Running the broker

Unpack the distribution — `relaymq-<version>.zip` or `.tar.gz`, from the repository's releases or
built as described under [Building](#building) — and run the script in `bin`. It needs Java 21,
found through `JAVA_HOME` or on the `PATH`, and nothing else.

```bash
relaymq-<version>/bin/relaymq --data ./relaymq-data --port 7999
```

```
bin/relaymq          the broker                     (relaymq.cmd on Windows)
bin/relaymq-admin    the administration CLI
bin/relaymq-passwd   prints a line for a user file
lib/                 every jar: the broker, the client, the JMS provider, and what they need
service/             a settings file to start from, and what runs the broker as a service
LICENSE, CHANGELOG.md, THIRD-PARTY-NOTICES.txt, licenses/
```

Every command in this document written as `relaymq`, `relaymq-admin` or `relaymq-passwd` is one of
those three scripts, with `bin` on the `PATH`. `RELAYMQ_OPTS` passes options to the JVM, so
`RELAYMQ_OPTS=-Xmx2g` is how the heap is sized. A broker started this way reports the version it was
built as; one run from a development tree's classes reports `development`, because there is no jar
to read it from.

An application takes what it links against from `lib/` as well: `relaymq-client`, `relaymq-protocol`,
`relaymq-api` and the Netty jars for the native client, and `relaymq-jms` with `jakarta.jms-api` on
top of those for JMS. Nothing is shaded, so the client can be taken without the broker.

```
  --config FILE   read settings from a file; see below
  --check         say what the broker would start with, and stop
  --data DIR      data directory (default: ./relaymq-data)
  --port N        TCP port, 0 for any free port (default: 7999)
  --amqp-port N   TCP port for AMQP 1.0, 0 for any free port, or 'off'
                  (default: 5672, the port IANA assigns to AMQP)
  --bind ADDRESS  interface to bind (default: 127.0.0.1)
  --sync POLICY   ALWAYS | INTERVAL | NEVER (default: ALWAYS)
  --prune-period MINUTES   how often to discard log records recovery no
                  longer reads, or 'off' (default: 60)
  --broker-threads N       threads running queue work, which block on fsync
                  (default: 4x cores, 16 to 64). Also how many writes can
                  share one disk flush, so it bounds write throughput
  --body-cache MB heap spent caching message bodies, or 0 (default: 64).
                  Not a correctness setting: a persistent body is read
                  back from the log, and 0 is slower and just as safe

  --min-free-disk MB        accept no new message while less than this is
                  free on the data directory's volume, or 'off'
                  (default: 512)
  --max-queue-depth N       the most messages one queue may hold, ready
                  and in flight together, or 'off' (default: off)
  --max-connections N       the most clients connected at once, both
                  listeners together, or 'off' (default: off)

  --broker-id ID  this broker's name, as replicas are counted by
  --peer ID@HOST:PORT       a member of the cluster, repeated once per
                  member including this one; the brokers then elect
                  their own leader
  --election-timeout SECONDS  how long without hearing from a leader
                  before standing for election (default: 3)

  --role ROLE     leader | follower, for a fixed assignment instead of
                  an election; see Availability
  --leader HOST:PORT        the leader to follow
  --minimum-replicas N      replicas a write must reach before it is
                  acknowledged (leader only; in a cluster this is the
                  election majority and is not configurable)
  --replica-user NAME       the account this replica uses
  --replica-password-file FILE  a file whose first line is its password
  --replica-password-stdin  its password, read from standard input
  --leader-trust FILE       the CA that issued the leader's certificate
```

It exits with status 3 when a write to its log has failed and it has to be
[started again](#a-write-the-disk-refuses), so run it [as a service](#as-a-service). A command line,
a TLS file or a data directory it will not start with, one that
[another broker is using](#one-broker-to-a-directory) included, is status 2, and the reason in a
sentence. An address or a port it cannot have is status 1, since it may be had in a moment.

Every default is the one that cannot lose a message or expose a queue by accident. Binding beyond
loopback is **refused** unless `--users` and `--policy` are given; see [Security](#security) for the
flags and for the other configurations the broker will not start with.

### Settings in a file

```
# relaymq.conf
data = /var/lib/relaymq
bind = 0.0.0.0
admin-port = on
users = users
policy = policy
tls-cert = broker.crt
tls-key = broker.key
```

```bash
relaymq --config /etc/relaymq/relaymq.conf --check    # exits 0, or says why not
relaymq --config /etc/relaymq/relaymq.conf
```

The keys are the flags without their dashes, and both are read by the same code, so there is nothing to
learn twice and nothing that one takes and the other does not. A flag without a value is `true` or
`false`. Everything after the `=` is the value: a Windows path is written as it is, without quotes or
doubled backslashes, and a `#` begins a comment only at the start of a line.

- **The command line wins over the file**, except that a `--peer` there replaces the file's whole list.
  Two halves of two lists would be a third cluster, with a majority of its own.
- **A path in the file is relative to the file**, not to where the broker was started. Otherwise the
  same file would name a new and empty data directory each time somebody started the broker from
  somewhere else, and that looks exactly like a broker that has lost its messages.
- **A mistake stops the start.** An unknown key, a key given twice or a value that cannot be read is
  refused with the file and the line, and so is a setting that does nothing without another that is
  missing, as `tls-client-certificates` does without `tls-cert`.
- **No password goes in it.** `tls-key-password-file` and `replica-password-file` name files whose
  first line is the password, and work as flags too. `--tls-key-password` still does, on a command line
  that every user of the machine can read.

`--check` reads the settings and the user, policy and TLS files they name, refuses whatever a start
would refuse in them, and prints what would be in force and which line said so. It opens no data
directory and binds no port, so it can be run beside the broker whose settings are being changed. That a
port is free, or a data directory sound, is therefore not something it can say.

### As a service

The distribution carries what is needed in `service/`. Unpack the release where it is to stay, install,
edit the settings, start.

```bash
sudo tar --no-same-owner -xzf relaymq-<version>.tar.gz -C /opt     # Linux, with systemd
sudo JAVA_HOME="$JAVA_HOME" /opt/relaymq-<version>/service/linux/install.sh
sudo systemctl enable --now relaymq
journalctl -u relaymq
```

```powershell
# Windows, as an administrator, from the release's directory in C:\Program Files\RelayMQ
powershell -ExecutionPolicy Bypass -File service\windows\install.ps1
Start-Service RelayMQ
```

```bash
docker build -t relaymq -f service/container/Dockerfile .         # from the release's directory
```

| | Linux | Windows |
|---|---|---|
| Settings | `/etc/relaymq/relaymq.conf` | `C:\ProgramData\RelayMQ\relaymq.conf` |
| Messages | `/var/lib/relaymq` | `C:\ProgramData\RelayMQ\data` |
| What it says | the journal | `C:\ProgramData\RelayMQ\logs`, five files of 10 MB behind the current one |
| Java, and its options | `/etc/relaymq/relaymq.env` | `-Java` and `-Options` of `install.ps1` |
| Runs as | the user `relaymq` | the account `NT SERVICE\RelayMQ` |

Either way the broker starts with the machine, is started again five seconds after it fails, and is
**not** started again when it exits with 2: a start it refuses is for a person, and trying every five
seconds would bury the reason. (Docker cannot tell a 2 from another failure, and does try again.) On Windows that reason is in the event log as well. The settings start out
as the ones the broker has without any, so nothing outside the machine can connect until `bind`, `users`
and `policy` are set.

To move a service to a newer release, unpack that beside the old one, run its `install.sh` or
`install.ps1`, and restart the service. Both leave settings and messages alone, and on Windows the
directory, the Java and the options it was installed with are kept unless others are named. Read
[Upgrading](#upgrading) first. To remove it from Windows, run `uninstall.ps1`. To remove it from Linux:
`systemctl disable --now relaymq`, and delete `/etc/systemd/system/relaymq.service`.

The Windows service is a program of a few hundred lines, `RelayMqService.cs`, that `install.ps1` compiles
with the compiler Windows comes with. Windows will only run a program that answers its service manager, and
`java.exe` is not one. The usual answer is somebody else's wrapper, which would be a dependency to
license, ship and keep patched. It stops the broker with the Ctrl-C a person would use, so that the log is
closed and not cut off, and it holds the broker in a job, so that ending the service ends the broker too
and never leaves one behind with the port and the data.

A container has its own loopback, so a broker in one is reached by nobody until `bind = 0.0.0.0` is set,
and that needs `users` and `policy` as it does anywhere. The settings are mounted at `/etc/relaymq` and
the messages belong in a volume at `/var/lib/relaymq`. The first lines of the `Dockerfile` have the
command.

## Using the client

```java
// Against a secured broker.
ClientConfig config = ClientConfig.of("broker.internal", 7999, "orders-service")
        .withTls(ClientTlsConfig.trusting(Path.of("ca.crt")))   // or .systemTrust()
        .withCredentials("warehouse", password);                 // char[], wiped by the caller
```

```java
ClientConfig config = ClientConfig.of("localhost", 7999, "orders-service");

try (RelayMqClient client = RelayMqClient.connect(config)) {
    client.defineQueueIfAbsent(QueueDefinition.persistent("ORDERS"));

    // Durable on return.
    client.put("ORDERS", "order-4711");

    // Wait up to five seconds for work.
    RelayMqMessage order = client.receive("ORDERS", Duration.ofSeconds(5)).orElseThrow();
    process(order);
    client.acknowledge(order);

    // Consume one message and produce another as a single atomic step.
    try (ClientTransaction txn = client.beginTransaction()) {
        RelayMqMessage next = client.get("ORDERS").orElseThrow();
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

The one exception is `prepare`, which hands the transaction to a distributed transaction's
coordinator. After it, this handle can no longer resolve the transaction — not `commit`, not
`rollback`, and not `close` — and resolving it means naming the branch, from any connection and after
a restart of either end. It is therefore also the one thing here that closing cannot clean up after:
a prepared transaction nobody resolves holds its messages indefinitely, on purpose. See
[Distributed transactions](#distributed-transactions).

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

An error answer names the request it is about, and one whose caller has stopped waiting is logged
and dropped. Only an error under correlation id 0, which no request is ever sent under, is about the
connection itself. Up to 0.3.4 any error nobody was waiting for closed the connection, so a put that
timed out just before its `NOT_REPLICATED` came cost every other thread its transactions and leases.

### Following the leader

```java
ClientConfig config = ClientConfig.of("broker-1.internal", 7999, "orders-service")
        .withFailover("broker-2.internal", 7999)
        .withFailover("broker-3.internal", 7999);
```

Given every broker of a cluster, the client uses the one that leads. It tries each address in turn and asks
whether that broker leads before anybody is given the connection. It asks by beginning a transaction and
rolling it back: a follower refuses that with `NOT_LEADER`, it needs no permission, which reading the
replication status does, and a transaction with nothing in it writes nothing to the log.

- **If none leads it goes round again**, pausing once a round, until the connect timeout. Then it throws, and
  names every address and what became of it. An election takes a few seconds, so leave the timeout longer
  than one. Each address gets an equal share of the time left, because a machine that is switched off
  answers nothing and would otherwise use up all of it.
- **It looks again when the connection drops, or when a command is answered `NOT_LEADER`.** The next address
  is asked first. This is the ordinary reconnection, with its backoff, so a client that should move quickly
  after a long outage wants a `ReconnectPolicy` whose longest wait is a second or two and not thirty.
- **No command is sent a second time.** The refusal goes to the caller, who knows whether to repeat it. What
  was already on its way to the old broker is given two seconds to be answered: closed at once, a producer
  with a hundred puts under way would be told that ninety-nine may or may not have been stored.
- **It leaves a broker that has gone silent.** A machine that loses its power, or its network, closes nothing,
  and the operating system may take a quarter of an hour to notice. A client that has heard nothing for a
  quarter of its request timeout sends a ping, and after three quarters it goes to look for the leader. A
  broker answers a ping while it holds a long wait open, and anything it sends will do, as does progress in
  writing a large message. Silence is counted in eighths of the timeout, so that a process that had been
  suspended does not wake up and give up a good connection. A client that is idle does the same, before its
  next message has to be the one that finds out. The old connection is kept for one more request timeout, for
  answers that come late, and a call under way is told that it timed out and may or may not have been applied.
- **A consumer that is waiting hears of it too.** A broker that stops leading answers every parked `Get` with
  `NOT_LEADER` at once. It used to leave them for up to thirty seconds and then say that there was no message.
- **`NOT_REPLICATED` is no reason to move.** It comes from the broker that leads, about a message on its disk.
- **A wrong password is told to each broker once** in one connect, since each counts them.
- Over TLS each broker's certificate has to be for the address it was dialled by.

With one address none of this happens. The client stays with that broker, follower or not, which is what
`relaymq-admin` needs. All the addresses must be of one cluster: brokers that do not replicate to each other
all lead, and a client given two of them would leave some of its messages on each.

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
| `ConnectionException` | The transport failed, or there was no connection, or none of several brokers leads. |
| `RequestTimeoutException` | The broker did not answer in time. |
| `SessionLostException` | A reconnection invalidated this transaction or message. |

A security refusal arrives as a `BrokerException` carrying `AUTHENTICATION_FAILED`, `NOT_AUTHORIZED`
or `TLS_REQUIRED`, or `TOO_MANY_ATTEMPTS` if the password was [not looked
at](#guessing-a-password). A reconnection re-authenticates: the credentials are sent again and
checked again, rather than the old session being resumed on trust, which is why `ClientConfig` keeps
them for the life of the client rather than for one handshake.

A [limit](#limits) arrives as a `BrokerException` too, carrying `QUEUE_FULL`, `STORAGE_LOW` or
`TOO_MANY_CONNECTIONS`, and `isResourceLimit()` asks about all three at once. Nothing was wrong with
the request, and sending the same one again later is the right thing to do, which is what the
predicate is for. `TOO_MANY_ATTEMPTS` is worth another try too, after the time it names, and is not
one of the three: what ran out was not room, and the password may still be the wrong one. A client
with a reconnection policy that is refused for `TOO_MANY_CONNECTIONS` backs off and tries again like
any other failed attempt.

## Using JMS

`relaymq-jms` is a Jakarta Messaging 3.1 provider, so an application written against `jakarta.jms`
runs on RelayMQ without knowing what is underneath it.

```java
ConnectionFactory factory = new RelayMqConnectionFactory("localhost", 7999);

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
`relaymq-client` or the broker's own configuration first.

Against a secured broker, `createConnection(userName, password)` works as the specification intends,
and a factory can carry credentials for every connection it makes:

```java
ConnectionFactory factory = new RelayMqConnectionFactory("broker.internal", 7999)
        .withTls(ClientTlsConfig.trusting(Path.of("ca.crt")))
        .withCredentials("warehouse", password);
```

A refusal arrives as `JMSSecurityException` with the error code `RelayMQ-SECURITY`, whether it was the
credentials or the policy that refused — so an application can tell "you may not" from "that did not
work" without reading the message. The specification hands passwords over as a `String`, which is in
the string pool before the provider is called and cannot be taken back out;
`withCredentials(String, char[])` avoids that and is the better way to configure a factory.

For a cluster, name the other brokers with `withFailover(host, port)`, once for each. A connection then
[follows the leader](#following-the-leader). The move is not hidden: the call that met it throws, a
transacted session's open work is lost, and the application repeats what it needs to.

### What is supported

Point-to-point queues, `TextMessage` and `BytesMessage`, priority, time to live, transacted
sessions, `AUTO_ACKNOWLEDGE`, `CLIENT_ACKNOWLEDGE` and `DUPS_OK_ACKNOWLEDGE`, synchronous
`receive()`, `MessageListener`, `start()`/`stop()` gating, `recover()`, message selectors, and
messages copied in from another provider.

`JMSReplyTo` may be a queue or a topic. A topic travels in a property of its own,
`RELAYMQ_JMS_ReplyToTopic`, and not as `JMSReplyTo` with a mark beside it: releases up to 0.3.4 read
that property as a queue's name and would send their answer to whatever queue had the topic's name.
They find no reply-to, as they always have. A destination that could not be replied to is refused at
the send.

Topics too: `createTopic`, publish and subscribe, wildcard topic filters, durable subscriptions that
accumulate across connections and restarts, shared durable and shared non-durable subscriptions,
`unsubscribe`, per-subscription selectors, and the pre-2.0 `TopicConnectionFactory` /
`TopicConnection` / `TopicSession` / `TopicPublisher` / `TopicSubscriber` interfaces alongside the
JMS 2.0 ones. See [Topics and publish/subscribe](#topics-and-publishsubscribe).

### What is refused, and why

Refused with a `JMSException` carrying `RelayMQ-UNSUPPORTED` and a sentence saying why — never
silently ignored, because an application that is told nothing assumes it got what it asked for.

| Not supported | Why |
|---|---|
| `noLocal` on a topic subscriber | The broker does not record which connection published a message, so a connection's own publications cannot be excluded. A subscriber told it got `noLocal` would be wrong about every message it then sees. |
| `QueueBrowser` | No command reads a message without leasing it, so browsing would take messages away from real consumers. |
| `ObjectMessage` | It would deserialise whatever a sender put on a queue. Serialise into a `BytesMessage` instead. |
| `MapMessage`, `StreamMessage` | The wire format carries bytes and string properties; `BytesMessage` covers it. |
| Temporary destinations | The broker has no queue or topic whose life is tied to a connection. A non-durable subscription is close, but it is named and it is not a destination. |
| `JMSContext` | The simplified API hides when an acknowledgement is sent, which is the thing worth seeing. |
| Asynchronous send, delivery delay | The broker makes a message available as soon as it is logged, and this provider sends on the caller's thread. |
| `XAConnectionFactory`, `XASession`, `XAResource` | The broker does two-phase commit — see [Distributed transactions](#distributed-transactions) — but the JMS mapping onto it is not written yet. It is the next milestone, and until then a transaction manager that asked this provider to enlist would be told it had, by an object that only ever commits locally. |

### Delivery mode against a per-queue store

JMS picks persistence per message; RelayMQ fixes it per queue. The two meet like this:

- `NON_PERSISTENT` to a persistent queue is **accepted**. Being stored more durably than asked for
  harms nobody and the specification permits it.
- `PERSISTENT` to a non-persistent queue is **refused**, with `RelayMQ-DURABILITY`. Accepting it
  would lose messages on a restart that the sender was told would survive one.

### Where the lease shows through

RelayMQ leases a message and expects the acknowledgement before the lease lapses, so each JMS
acknowledge mode becomes a policy for when that acknowledgement is sent:

| Mode | When the broker is told |
|---|---|
| `AUTO_ACKNOWLEDGE`, `DUPS_OK_ACKNOWLEDGE` | As the message is handed over: on return from `receive`, or after `onMessage` returns normally. A listener that throws does not acknowledge, so the message is redelivered. |
| `CLIENT_ACKNOWLEDGE` | On `Message.acknowledge()`, which settles every message the session has delivered — not just that one. In every other mode the call is ignored, as JMS says. |
| `SESSION_TRANSACTED` | On `commit()`. `rollback()` returns the messages for redelivery with their backout counts advanced. |

Closing a non-transacted session **releases** whatever it still held: the messages go back on their
queues at once rather than waiting out a visibility timeout, and neither count moves. A consumer pool
scaling down should not spend its messages' tolerance for poison on the way out. Two deliveries are
left out of that, each for a reason. A transacted session's, because the rollback has already
returned those messages and said why. And one a listener threw on, which is the clearest failure
report the JMS API has — those are left to their leases, so that closing cannot quietly withdraw a
failure the application already reported.

Closing waits about six seconds for a listener that is in `onMessage`, and not at all when it is
that listener that is closing. After that its message is left with it, and so is the transaction the
message is in: they are settled when the listener returns, as its mode has it. Until then a listener
that did not close the session itself may still acknowledge, send and commit. Giving the message
back under the listener would have a second consumer do the same work at the same time. A message
that arrives after the close goes back to its queue without reaching the listener.

A listener may close its own connection. The connection to the broker then stays open until the last
listener that called `close()` has returned and its message is settled, so one that closes and never
returns keeps it open.

In every mode the lease is the limit. An application that holds a message past the queue's
visibility timeout will see it redelivered and its late acknowledgement refused; that is the
broker's contract and this provider does not hide it. When `Message.acknowledge()` covers several and
one of them is too late, the others are still acknowledged before it throws.

An indefinite `receive()` is made of bounded waits of five seconds, so that `close()` can bring a
blocked receive back — the broker cannot cancel a request it has already parked. Closing therefore
returns a blocked `receive()` within five seconds at worst.

### When the connection is lost in a transaction

The broker rolls the transaction back as the connection drops, and the client connects again by
itself. A listener that commits every ten messages may then have been given four of them in a
transaction that is gone. The session goes on in a new one, so that messages keep coming, but the
next `commit()` is refused with `TransactionRolledBackException` (error code `RelayMQ-SESSION-LOST`)
and rolls back what came after the loss as well. Committing the six that are left would tell the
application that all ten were done. All ten are delivered again. The `ExceptionListener` hears of
the loss once, when it is found; `rollback()` simply starts afresh.

The same is done when a delivery's acknowledgement is not answered. The broker may have put the
message in the transaction, and the application was never given it, so a commit could settle a
message nobody has seen.

Nothing that goes wrong with one message ends a listener's thread. Properties are whatever a sender
wrote, so a topic or a reply-to that names nothing is left out rather than thrown on, and any other
failure, an `Error` from the listener included, goes to the `ExceptionListener` and the next message
is fetched.

## AMQP 1.0

A second listener, on the port IANA assigns to AMQP, speaking OASIS AMQP 1.0. It exists so that
clients this project did not write can use the broker.

One such client is tested against on every build: **Apache Qpid's JMS client**, which carries Qpid
Proton's Java codec, so proton-j's reading of the specification is what the tests measure against.
Nothing else has been tried. The AMQP libraries for Python, .NET, Go and Rust mostly sit on Proton's
C implementation, which is a different codebase and makes different choices within what the
specification allows — so they are a reasonable expectation and not a claim. If one of them does not
work, that is a defect here until shown otherwise.

```bash
relaymq --data ./relaymq-data --port 7999 --amqp-port 5672
```

```java
// Nothing of this project appears in this code. It is Apache Qpid's JMS client.
ConnectionFactory factory = new JmsConnectionFactory("amqp://127.0.0.1:5672");
try (Connection connection = factory.createConnection()) {
    connection.start();
    Session session = connection.createSession(Session.AUTO_ACKNOWLEDGE);
    MessageProducer producer = session.createProducer(session.createQueue("ORDERS"));
    producer.setDeliveryMode(DeliveryMode.PERSISTENT);
    producer.send(session.createTextMessage("order-4711"));
}
```

The queue must already exist; see [the administration CLI](#the-administration-cli). An address that
names no queue is refused with `amqp:not-found` naming it, rather than created.

Transactions need nothing added either — `SESSION_TRANSACTED` is all of it, and the coordinator link
underneath is the client's business, not the application's:

```java
Session session = connection.createSession(Session.SESSION_TRANSACTED);
MessageConsumer consumer = session.createConsumer(session.createQueue("ORDERS"));
MessageProducer producer = session.createProducer(session.createQueue("SHIPPED"));

Message order = consumer.receive(5000);
producer.send(session.createTextMessage(process(order)));
session.commit();   // the consume and the send commit together, or neither does
```

### Interoperability is tested, not asserted

`AmqpInteropTest` and `AmqpSecurityInteropTest` run a real third-party client against a real broker
over a real socket. That matters more than the number of tests behind it: every other test in this
repository was written by whoever wrote the code it covers, so a misreading of the specification
would be in both halves and agree with itself. Qpid's client cannot agree with a misreading.

It found two, in the first ten minutes:

- **A `multiple` field was being written as a list.** AMQP declares several fields — a link's
  `outcomes` and `capabilities`, a connection's locales, the SASL mechanism list — as `multiple`,
  which means one bare value or an *array*. A list is neither. Proton answers one with
  `amqp:decode-error` and "Incorrect type used", then hangs up. The codec read arrays correctly and
  round-tripped its own output, so every test passed; the broker was simply unusable. The second
  instance of the same mistake was in the SASL mechanism list, which is the *first frame a client
  sees*, so the broker accepted connections and served nobody.
- **A transaction coordinator was failing to decode.** A client asking for a transacted session
  attaches a link whose target is a `coordinator`, a different described type in the field where a
  queue's address belongs. Refusing to decode it took the whole connection down with a codec error,
  where the honest answer was one line: at the time, this broker had no transactions over AMQP. It
  has them now (below), but the decoding fix was worth having on its own — a described type a broker
  does not implement should still be read far enough to be refused by name.

A third defect was a race the client provoked rather than a misreading. The frame decoder has to be
switched from frame mode back to header mode between the SASL outcome and the second protocol
header, and it was being switched after the outcome was written — by the broker thread, while the
I/O thread was already reading the client's reply. A fast client's header then arrived first and
`"AMQP"` was decoded as a frame length of 1,095,586,128 bytes. It failed about one connection in
fifty, which is the worst possible frequency: often enough to lose production traffic, rare enough
to be dismissed as the network.

Interoperability catches a misreading but says nothing about whether a test is testing anything, and
a suite that passes on the first run is exactly when that question is worth asking. The transaction
tests were checked by breaking the code on purpose: disabling the rollback-on-disconnect path failed
four tests and no others, turning the unknown-transaction guard into a silent fallback failed the one
test written for it, and leaving the broker's internal coordinator marker on the wire failed the
byte-level assertion while the round-trip test beside it passed — which is the same blind spot the
`multiple`-field defect above hid in.

### The three scopes

AMQP nests three things where the native protocol has one.

| | What it is | What it bounds |
|---|---|---|
| **Connection** | the socket, and the security context settled by SASL | who you are |
| **Session** | a window of delivery ids, numbered independently of every other session | how many deliveries may be in flight |
| **Link** | one direction of flow between a client and one queue | credit: how many messages may be sent |

A client may open several sessions on a connection and several links on a session, and none may
interfere with another. A connection is pinned to one broker thread for its life, so the state of
all three needs no locking.

### Closing with an error, so that the error arrives

When the broker ends a connection for a reason — the connection limit, a frame it cannot decode, a
second `open` — the reason travels in its `close`, and it is all the client is told. It is only told
if it gets to read it.

Writing the `close` and closing the socket straight after looks like the same thing and is not. A
client that has already sent its next frame has put bytes in a socket nobody will read; closing a
socket in that state is a reset, the reset can overtake the `close` that was written just before
it, and on Windows it discards what the client had received and not yet read. The client reports
an aborted connection, and whoever is looking at it has no idea the broker was full.

So after a `close` of its own the broker goes on reading, which is what AMQP asks for (2.4.3). It
acts on nothing it reads; the client's `close` is the one frame it is waiting for, and the socket
goes when that arrives or when the client hangs up. A client that does neither is given five
seconds. What it holds for those seconds is a socket and nothing else: its messages went back to
their queues and its place in the [connection count](#connections) was given up when the `close`
was written, so a refused client being slow does not keep the next one out.

A `close` the client starts is answered and closed at once, since the client has by definition
finished sending. So is an error before any `open`, where no `close` is written because a peer that
has seen no `open` could not make sense of one. `AmqpCloseTest` holds both halves: what the
connection asks of its output, frame by frame with no clock in it, and what a real socket then
does, where the only assertion about time is a lower bound.

This was found by CI and not by reasoning: see
[what the first runs found](#what-the-first-runs-found).

### Credit, which the native protocol does not have

An AMQP sender may not send until the receiver has said how much it will take. That is the one
thing this protocol has that the native one does not, and it cuts both ways:

- **For a consumer**, the broker holds messages back until a `flow` grants credit and sends at most
  that many. A slow consumer applies backpressure by not granting more — it does not have to poll,
  and it cannot be flooded. When the queue is empty and credit remains, the broker waits, and a
  `put` from anywhere wakes it; that is the same mechanism as a parked `Get`, reached differently.
- **For a producer**, the broker grants a window on attach and tops it up as each message becomes
  durable. A producer can have several writes in flight but not an unbounded number.

A `drain` — the client asking "send what you have, then tell me you are at the end" — consumes the
remaining credit without a transfer and is answered with a `flow`, which is how a client implements
`receiveNoWait` against a queue that might be empty.

### What an outcome means

A receiver settles a delivery with one of four outcomes, and they are four different things. A
broker that collapses them loses something a user can see. The table has a fifth row, for the
delivery that is never settled at all, because that is the case a broker is most tempted to guess at.

| Outcome | What the client is saying | What the broker does |
|---|---|---|
| `accepted` | handled | acknowledge; the message is gone |
| `released` | I am not taking this | back on the queue, **neither count touched** |
| `rejected` | I tried and it is bad | **backout count**; dead-letter once past `maxRedelivery` |
| `modified` with `delivery-failed` | I tried and failed | the same |
| `modified` with `undeliverable-here` | do not send it to *me* again | the same; see below |
| nothing at all | — | **abandonment count**; dead-letter once past `maxAbandoned` |
| anything unrecognised | — | treated as `released` |

The distinction between `released` and the rest is the one that costs messages if you get it wrong.
A client that means "I am not taking this" and a client that means "this message is bad" have to be
told apart, or a consumer shutting down takes a queue's worth of messages to the dead letter queue on
its way out and the operator finds them with nothing in any log to say why. The native protocol had
no way to express it — `negativeAcknowledge` always advanced the count — so `QueueManager.release`
was added for this, and in version 10 a native `Release` command to reach it. Until then only AMQP
clients could say it, and the gap had already cost something: `relaymq-admin get QUEUE` without
`--ack` handed the message back with a nack, so **six looks at a message dead-lettered it** at the
default limit of five. Browsing is not consuming, and it is not failing either.

A caution, measured rather than assumed: a client shutting down cleanly does **not** necessarily
release anything. Qpid's JMS client attaches with `default-outcome: modified{delivery-failed: true}`,
and on `Connection.close()` it sends exactly one disposition — `modified{delivery-failed: true}` for
the message the application received and did not acknowledge — and then closes the connection
outright, with no disposition and not even a detach for the rest of its prefetch. So the `released`
row protects the clients that use it, and the last row of the table is what protects everyone else.

`undeliverable-here` is folded into "count the attempt" rather than honoured exactly: it asks that
this particular consumer not see the message again, and this broker has no per-consumer routing.
Counting it is the closest true thing, and it at least stops a consumer looping on a message
forever. An unrecognised state is read as `released` and never as `accepted`: guessing `accepted`
would throw a message away on the strength of a frame nobody understood.

A verdict on a delivery that is [no longer the client's](#whose-delivery-it-is) does none of this. If the
client left the settling to the broker, which is how it asks for an answer, it is told `released` instead
of what it said, for those deliveries out of the range and not for the others. A client that settled as it
spoke has asked for no answer and gets none.

### What a returned delivery counts

The last row of that table is the hard one, and getting it wrong cost this broker the same messages
the `released` row was added to protect. A consumer that says *nothing* — its socket dropped, its
lease ran out — used to be treated exactly like one that said `rejected`, and a prefetch makes that
ruinous: Qpid's client asks for a thousand messages by default, so one dropped socket returns a
thousand deliveries at once, of which the application has seen a handful. At the default limit of
five, **five reconnections would dead-letter a queue's worth of work nobody had ever looked at**, and
a flaky afternoon on the network would read afterwards as a thousand poison messages.

The broker cannot tell these apart. A delivery it never heard about might have been processed and
failed, or might have sat untouched in a client's buffer — nothing on the wire distinguishes them,
and no amount of care in the broker invents the information. What it *can* do is stop asserting the
one it does not know. So a message carries two counts:

| Count | Advanced by | Limit | What it means |
|---|---|---|---|
| **backout** | `rejected`, `modified` with `delivery-failed`, a native nack, a rolled back transaction | `maxRedelivery`, 5 | a consumer tried this message and reported that it could not handle it |
| **abandonment** | a dropped connection, a torn-down link, a lease or a consumer hold that ran out | `maxAbandoned`, 100 | the message went out and nothing came back, which may mean nothing at all |

Either limit dead-letters, and a dead-lettered message is annotated with both
(`RELAYMQ_RedeliveryCount`, `RELAYMQ_AbandonedCount`), because *which* limit was reached is the first
question an operator asks: consumers keep failing at this message, or consumers keep vanishing while
holding it. Those have different causes and different fixes.

**On a dead letter queue both counts start again.** What the message arrives with is the record of the
queue that gave up on it, and nothing that happened on this one. It also cannot be moved any further: a
dead letter queue rarely has one of its own. Up to 0.3.4 the old count was still held against it, so a
message that had been abandoned a hundred times arrived at its limit, and **the first person to take it from
the dead letter queue and not answer lost it**: a look that ended in a dropped connection was enough. The
same went for a rejected message on a dead letter queue somebody had defined. The dead letter queue that the
broker makes for itself now never gives up on anything, since the only thing it could do is throw it away.
One that was defined keeps to the limits it was defined with, counted from the message's arrival. The two
are told apart by their settings: no limit on failures, nowhere to send a message, and the ordinary limit on
silence is what the broker makes.

**Why the abandonment count exists at all**, rather than returning such a delivery untouched: a
consumer that crashes on the same message every time it starts would otherwise keep its queue stopped
for good, and the classic reason to have a backout count in the first place is exactly that message.
The limit is high because a hundred restarts with nothing ever acknowledged is not a flap — it is a
consumer that is never going to succeed — and low enough that the loop ends.

**What a consumer is told** is both counts added together, in AMQP's `delivery-count` and in JMS's
`JMSRedelivered`. Those ask "might I have seen this before", which a dropped connection answers yes
to just as a rejection does; it is only the dead-lettering decision that needs to know which kind of
return it was.

**What the evidence is.** `AmqpBackoutCountTest` builds the frames by hand, which is the only way to
state the cases exactly — but the defect was about *Qpid's* prefetch, and a test written against this
broker's own driver is not evidence about Qpid. So it was also run out of process, against a broker
running as its own process, with the real client.

Fifty messages on a queue with `maxRedelivery 2`, `maxAbandoned 100` and a dead letter queue. A
Qpid JMS consumer with the client's default prefetch of a thousand, in a JVM of its own, receives one
message under `CLIENT_ACKNOWLEDGE`, acknowledges nothing, and is killed with `Stop-Process -Force` —
a reset socket, not a close. Five times:

```
CYCLE 1  broker handed over 50 | first=order-1 redelivered=true deliveryCount=3 | ORDERS depth 50 DLQ depth 0
CYCLE 2  broker handed over 50 | first=order-1 redelivered=true deliveryCount=4 | ORDERS depth 50 DLQ depth 0
CYCLE 3  broker handed over 50 | first=order-1 redelivered=true deliveryCount=5 | ORDERS depth 50 DLQ depth 0
CYCLE 4  broker handed over 50 | first=order-1 redelivered=true deliveryCount=6 | ORDERS depth 50 DLQ depth 0
CYCLE 5  broker handed over 50 | first=order-1 redelivered=true deliveryCount=7 | ORDERS depth 50 DLQ depth 0
```

The prefetch is real — the broker hands over all fifty every time — and the delivery count the client
is shown climbs past the limit of two while nothing is dead-lettered. The broker's own view says why:

```
$ relaymq-admin get ORDERS
message 1 on ORDERS (priority 4, redelivered 0 time(s), abandoned 7 time(s))
```

Seven returns, none of them blamed on a consumer. Before this change, cycle 3 would have moved all
fifty to the dead letter queue. And the other half, with the same client: a transacted session that
receives one message and calls `rollback()`, three times over, against `maxRedelivery 2`. On the
third the queue went to `depth 0` and the dead letter queue to `depth 1`. A consumer that says it
failed still reaches the dead letter queue exactly as fast as it always did.

### Transactions, which arrive as messages

AMQP has no begin-transaction frame. A client that wants a transaction attaches a link whose
*target* is a `coordinator` rather than a queue, and then sends `declare` and `discharge` down that
link **as the bodies of ordinary messages**. The answer is the `disposition` for that message: a
`declared` outcome carrying a `txn-id`. Work joins a transaction by putting a `transactional-state`
in the `state` field of a `transfer` (a put) or a `disposition` (an acknowledgement), not by putting
the session into a mode.

That design is better than it first looks. Because a transaction is named in every frame that joins
it rather than implied by the session, a client can run two at once, and a broker can tell the
difference between "this message is on the queue" and "this message is in your transaction" in the
acceptance itself. It is also why a transaction cannot be bolted on at the session layer: the txn-id
has to be resolved on the path of every put and every acknowledgement.

The mapping onto the broker's own local transactions is direct. A `declare` opens one and the txn-id
handed back is the broker's own transaction number, eight bytes big endian, which is readable in a
frame trace and is none of a client's business. A `discharge` commits or rolls back. Underneath, an
AMQP transaction is the same transaction the native protocol and `relaymq-jms` use, with the same
log-before-apply rule: the commit record is forced to disk before the work becomes visible, so a
commit a client was told about has survived whatever happened next.

What it does with the awkward cases, each chosen so a client is never left waiting:

- **A transfer or disposition naming a transaction that is not open** is refused with
  `amqp:transaction:unknown-id` rather than ignored. For a put, the delivery is rejected. For an
  acknowledgement the whole **session is ended**, because ignoring it would leave the client
  believing an acknowledgement was pending in a transaction that will never be discharged, with the
  message stranded in a lease; ending the session hands every held message straight back. The rest of the
  connection goes on. It did not always: the client's own `end`, which AMQP requires of it, was answered as
  a mistake that closed the connection.
- **A commit that fails** is rejected with `amqp:transaction:rollback`, which is AMQP's way of
  saying the transaction is gone and was not applied.
- **A message accepted too late**, after it has gone to another consumer, or on a link whose right to it
  was withdrawn, spoils the transaction. Its commit is refused the same way and the rest is rolled back.
  The acceptance is often sent settled, so the commit is the first place there is to say so, and to commit
  the rest would be half of what the client asked for.
- **A message that was not taken** spoils it as well, if its sender may commit without knowing: one sent as
  settled and refused for whatever reason, any sent down a link this broker has closed, and the one over which it closes the link, because the right
  to use it was withdrawn. Otherwise a sender that is told `rejected` for one message can decide for itself
  what the others are worth.
- **A transactional disposition whose inner outcome is not `accepted`** is applied *immediately* and
  non-transactionally. A release or a rejection means the consumer is not taking the message, and
  holding that back until a commit would keep the message away from every other consumer for as
  long as the client kept its transaction open.
- **Every transaction still open** when its coordinator link detaches, its session ends, or its
  connection drops is **rolled back**. A transaction is not a durable object; nothing in it is
  visible, so there is nothing to preserve and no reason to make the next client wait for a timeout.
- **A pre-settled message on a coordinator link** detaches that link with `amqp:invalid-field`. The
  client asked for a transaction id and declined to hear the answer, and declaring a transaction
  nobody could ever discharge would leak one per request.

Transactions are scoped to the session that declared them, which follows from offering
`amqp:local-transactions` and not `amqp:multi-ssns-per-txn`.

### Link recovery, which is how a resend stops being a duplicate

A producer sends a message and the acknowledgement does not come back. It cannot tell whether the
broker stored the message and the answer was lost, or whether the message was lost, and it has to
choose between resending — risking a duplicate — and not resending — risking a loss. No amount of
care on the producer's side settles this, because the information it needs is on the broker.

A consumer has a way out of the matching problem: it can discard a message it has seen before,
because `Message.id()` is stable across redeliveries, and the README has said so since milestone 1.
A producer has no equivalent. That asymmetry is why the producing direction was built first, and why
it is the direction that is **durable**: it is the half the application cannot do for itself. The
consuming direction came next and is a different promise, described in
[The consuming direction](#the-consuming-direction-a-consumer-that-asks-to-be-waited-for) below.

**How a client asks for it.** Two things. The link's `rcv-settle-mode` must be `second`, and each
transfer must carry a delivery tag. That is all; both are ordinary AMQP, and a client that asks for
neither is unaffected.

**Why the settlement mode is the gate.** In the default mode the broker settles an incoming delivery
the moment it accepts it, which leaves nothing for a resend to be recognised against — the sender's
claim and the broker's memory of it end in the same instant. `second` keeps the delivery open until
the sender gives it up, and that interval is the whole mechanism. So this is not a mode the broker
could usefully honour in spirit while settling early.

**What the broker remembers.** For each open delivery: who sent it (the user, the queue and the
container id), the link name, the tag, and the message id it stored. Three opaque strings and a
number, written *inside* the put record rather than in one of their own — because a crash between storing a message and recording how
to recognise its resend would leave the broker holding a message it could no longer identify, which
is exactly the duplicate the mechanism exists to prevent. One record cannot be half written.

**What that buys.**

```
producer                                     broker
   |-- attach(orders-producer, second) ------->|
   |<------------------- attach(unsettled: {}) |
   |-- transfer(tag=order-1) ----------------->|   stored, logged, forced
   |<--------- disposition(accepted, settled=false)   claim stays open
   |                                           |
   |  ...the broker is killed, and restarts... |
   |                                           |   claim rebuilt by replay
   |-- attach(orders-producer, unsettled: {order-1}) -->|
   |<---- attach(unsettled: {order-1: accepted})|   "I already have that one"
   |-- transfer(tag=order-1, resume=true) ---->|   recognised, not stored again
   |<--------- disposition(accepted, settled=false)
   |-- disposition(settled=true) ------------->|   claim released, tag reusable
```

The attach's unsettled map is the whole of it from the client's side: a tag listed there as
`accepted` must not be sent again, and a tag missing from it never landed and must be. While the
replicas are behind, what is held is listed without an outcome. The sender resumes those to find
out, and the answer waits for the replicas.

**The decisions, and what each one costs.**

- **A tag is released on settlement, not kept forever.** AMQP only requires a tag to be unique among
  a link's *unsettled* deliveries, so a sender may reuse one afterwards. A broker that kept the old
  entry would answer the next genuine message with "already have it" and drop it silently. So
  settlement is recorded in the log too — losing that record costs one redundant round trip on the
  next attach, where inferring settlement would cost a message.
- **A claim outlives the message.** Once consumed and acknowledged, the message is gone but the
  sender still has not settled, so a resend is still a resend and is answered as one. Answering it
  as new would put a duplicate on a queue whose consumer has already dealt with the original.
- **A claim belongs to one user, on one queue.** Up to 0.3.2 it was filed under the container id, the
  link name and the tag, all of which are whatever a client says they are. A user who gave the same
  three as another could claim a tag first, on any queue at all, and the other's message was then
  answered `accepted` as a resend and stored nowhere. The same names listed what the other had open
  and gave it up. No malice was needed either: one producer with one link name on two queues did it to
  itself. The user and the queue are now part of the name a claim is filed under, each with its length
  in front, so that no choice of one reads as another. Anonymous users are all one user, and between
  them only the queue tells claims apart.
- **What an older release filed is still honoured.** The record has not changed shape, only what is
  written in its first field. A claim under a container id alone is answered for and released as it was,
  on a link to the queue it is on and no other. It proves no user, because nothing was written down
  that could. Nor would one that looked like the new kind, because the container id it is written in was
  never checked. There are no more of them once those senders have settled or closed.
- **A delivery sent already settled is not claimed.** Its sender has given it up in advance and will
  never release a claim, so one that was kept answered for the next message under that tag. An open
  delivery sent again as settled is given up there and then.
- **Claims go with their queue.** They outlive their message, but a sender gives one up on a link to the
  queue, and there can be no such link once the queue or subscription has been deleted. Those claims
  used to hold on to their part of the log for good.
- **The same message sent again before the first is on the disk is stored once.** A sender that loses its
  connection may be back, and sending again, while the force it was waiting for is still running. It is
  not told on attaching that the message is here, because that is not yet known. The resend waits for the
  record that is already on its way, and gets the first one's answer. For a message in a transaction that
  record is the commit.
- **A claim pins its log record against pruning**, because that record is the only evidence the
  broker ever took the delivery. An unbounded index is therefore an unbounded log, so there is a
  ceiling — 10,000 by default — past which a claimed put is refused with
  `amqp:resource-limit-exceeded`. Refused rather than quietly forgetting the oldest claim: forgetting
  a claim is how duplicates get in. `relaymq-admin info` reports **claimed deliveries** for the same
  reason, since a figure that will not come down is the explanation for a prune that reclaims
  nothing.
- **A closing detach forgets the link's claims; a dropped connection keeps them.** That is exactly
  what AMQP's `closed` flag means, and it is what bounds the index for a well-behaved client: a
  client that says it will never resume cannot leave claims nothing can release. That includes a
  delivery still on its way to the disk as the link closes, and one in a transaction not yet committed.
- **Only the leader answers for a claim, or gives one up.** Giving one up is a record, and until 0.3.2
  these were the only client's records written without asking who leads. A producer that settled, or
  closed its link, on a broker that had just been replaced made that broker write one of its own where
  the leader's next one belonged. The replica then asked for what came after it, the two agreed on
  epoch and leader, and a message acknowledged to somebody was missing from a broker that might be
  elected. The connection is now closed with `amqp:connection:forced`, naming the leader, and no
  detach is sent, because that would say the claims were gone.
- **A transaction's claims commit and roll back with it.** A sender resending after a rollback is
  sending something the broker does not have, and must be allowed to. One given up before the commit is
  gone, and the commit does not bring it back, which until 0.3.2 it did.
- **A message in several frames has one tag and one transaction, from the first.** The rest may say the
  delivery's id again, and until 0.3.2 that made the broker forget the other two: the message was stored
  outside its transaction. A sender may say on any frame that the delivery is settled.
- **Resuming a delivery the broker never had stores it.** The sender is wrong about what the broker
  holds; believing it would mean dropping a message on its say-so. A message wrongly stored twice can
  be deduplicated downstream; one never stored cannot be recovered at all.
- **A resend may carry no body.** A sender resuming purely to settle need not send the message again,
  so the claim is checked before the body is decoded — otherwise the broker would reject the very
  frame that was about to resolve the delivery.

**What the evidence is, and what it is not.** Nothing in JMS can reach any of this: a JMS client has
no link names, no delivery tags and no resume, so Apache Qpid's client — which is what proves every
other part of this implementation against someone else's reading of the specification — cannot
exercise a single line of it. That is a real gap and it is recorded as one. Two things were done
instead. The frames are built and read by hand in `AmqpLinkRecoveryTest`, against the specification
rather than against a convenient client. And the one structure that is new on the wire, the attach's
unsettled map, is handed to Qpid Proton's own encoder and decoder in `AmqpUnsettledMapInteropTest` —
because milestone 10 twice produced a frame this codec round-tripped perfectly and no real peer
would accept, and a map with binary keys and described values has the same shape of risk. Writing
that map as a list makes Proton answer `Decode Incorrect type used`, which is the same sentence
milestone 10's defects produced.

Out of process, over a socket, against a broker killed with `Stop-Process -Force`: 50 deliveries
sent and none settled, the broker killed and restarted, the producer reattaching and being told all
50 were already held, then resending all 50 — and the queue ending with 50 messages and a
`total enqueued` of 50, not 100. Every frame in that run was encoded and decoded by proton-j.

### The consuming direction: a consumer that asks to be waited for

The other half. A consumer takes a hundred messages, works through thirty of them, and its
connection dies. What happens by default is that all hundred go back on the queue and another
consumer starts again on the seventy — correct, and at-least-once, but it makes a network blip
indistinguishable from a consumer that failed, and it means the same work gets done twice.

What a client can ask for instead is to be waited for: its deliveries stay exactly where they are,
nobody else is offered them, and if it reattaches the same link inside its hold it is handed the
very same deliveries under the very same tags.

```
consumer                                     broker
   |-- attach(orders-consumer, source{expiry-policy: never, timeout: 30}) -->|
   |<-------- attach(source{expiry-policy: never, timeout: 30}) |  granted, and said so
   |-- flow(link-credit: 10) ----------------->|
   |<------------- transfer(tag=00000000) -----|   message 1, in flight
   |<------------- transfer(tag=00000001) -----|   message 2, in flight
   |                                           |
   |  ...the connection drops...               |   both kept, not requeued
   |                                           |
   |-- attach(orders-consumer, ...) ---------->|
   |<-- attach(unsettled: {00000000: -, 00000001: -}) |  "I am still holding these"
   |-- flow(link-credit: 10) ----------------->|
   |<-- transfer(tag=00000000, resume=true) ---|   the same delivery, not a copy
   |<-- transfer(tag=00000001, resume=true) ---|
```

**How a client asks for it.** The source's `expiry-policy` must be `never`, and the hold it wants
goes in the source's `timeout`. Nothing else changes.

**Why that is the gate.** AMQP's expiry policies are `link-detach`, `session-end`,
`connection-close` and `never`, and the default is `session-end`. A dropped connection satisfies the
first three, so under any of them the terminus has expired and its deliveries are nobody's — which
is this broker's behaviour and has been since it spoke AMQP at all. Only `never` asks to be waited
for. That default matters more than it looks: Qpid's client prefetches a thousand messages, and a
broker that kept every dropped link's prefetch would answer a bad afternoon on the network by making
its queues stop moving.

**Why it is deliberately not durable.** Making it durable would mean writing a log record every time
a message is handed to a consumer — making consuming cost what producing costs, after a whole
milestone spent on not paying for a flush you do not need. What that would buy is resumption across
a broker *restart*, and a consumer already has a cheaper answer to that: `Message.id()` is stable
across redeliveries, so it can discard what it has already seen. A producer has no such answer,
which is why that direction is durable. The asymmetry is the point, not an oversight.

**The decisions, and what each one costs.**

- **The hold is bounded, and the bound is echoed back.** Sixty seconds by default, ten minutes at
  most. A client that asked for an hour is answered with `timeout: 600` rather than its own number,
  because AMQP has the sender state what it will do and a client told "yes" would plan around an
  hour this broker was never going to keep.
- **A hold that runs out takes the same path as a lapsed lease**: the message goes back on the queue
  with its abandonment count advanced, and after enough of those it is dead-lettered. A client that asked
  to be waited for and then was not there inside its own stated window has failed by its own
  definition, and a feature that withholds messages from other consumers must not be able to
  withhold them forever.
- **They are kept for one user on one queue or topic.** The same container id and link name from another
  user, or on another queue, are another link: it is told of nothing, and closing it gives nothing up.
- **A delivery whose hold ran out is not reported at reattach.** Reporting it would have the client
  wait for a delivery that is already somebody else's.
- **One hold, written down twice, on one clock.** A hold is a deadline in two places: on the
  delivery's lease in the core, and on the suspension in the server's link registry, which is the
  only thing that knows *who* the deliveries are being kept for. They have to run out together, and
  for three milestones they did not — the registry read the wall clock while the core read the clock
  it was opened with, which is the same clock everywhere except a test. So the core's half could be
  tested exactly and the registry's half could not be tested at all: making a hold run out meant
  really waiting a minute. `QueueManager.clock()` is now published and the registry's three readings
  come from it, which is also what let mutation testing reach `sweepSuspendedLinks`.
- **A closing detach releases everything held under that link name; a dropped connection keeps it.**
  AMQP's own rule, and the one that bounds the mechanism for a well-behaved client.
- **Resumed deliveries go out before anything new.** Handing a consumer fresh work while its own
  unfinished deliveries wait would be a poor reading of what it asked for.
- **A resumed delivery keeps its tag and gets a new delivery id.** The tag is how the consumer
  recognises the delivery it is already holding; the id is numbered within a session, and that
  session has gone. Which is also why a link mints its tags from a counter of its own rather than
  from delivery ids: a resumed tag's number is one a new session's ids would reach again, and the
  second delivery to carry it would be one the consumer could not tell from the first.
- **`durable: 2` on a source is answered with `durable: 1`, not refused.** Milestone 12 refused it,
  and that was wrong: it conflated echoing the field with echoing the value asked for. The unsettled
  state is not durable here, and 1 — the node and its configuration are durable, its unsettled state
  is not — says exactly that in the field whose purpose is to say it, while still giving the client
  a link it can use.
- **At most a thousand links are held at once**, and past that the oldest suspension is given up
  rather than the newest refused: refusing would punish the link that is behaving in order to
  protect the one that left.
- **Held deliveries are counted where an operator looks.** `relaymq-admin queues` has a `HELD`
  column and `relaymq-admin queue NAME` a `held for consumers` row, because in flight with nobody
  holding it is exactly what a leaked lease looks like, and that is the first thing an operator
  would try to fix.

**What the evidence is.** The same shape as the producing direction, and for the same reason: the
frames are built and read by hand in `AmqpConsumerRecoveryTest`, because nothing in JMS shows a tag or
a resumed delivery. A JMS application can ask to be waited for all the same: Qpid's client sends
`never` for every durable subscriber.

Out of process, over a socket, against a broker running as its own process — every frame encoded and
decoded by proton-j — a consumer took 12 deliveries, accepted 4, and had its socket closed under it
with 8 open. Reattaching the same link name from the same container, it was told the broker still
held all 8, was granted the `never` policy and the 120-second hold it asked for, and received all 8
again: **same tags, `resume=true`, bodies identical, new delivery ids**. The queue finished at depth
0 with `total enqueued 12` and `total acknowledged 12` — 12 messages enqueued once and acknowledged
once, not 20 deliveries of 12 messages.

And the other half of the promise, because a feature that withholds messages has to be bounded: a
consumer that took 4, accepted 1, dropped, and never came back. Immediately after the drop the queue
read `depth 0, in-flight 3, held 3`; sixty seconds later — its own stated hold — it read
`depth 3, held 0`, and the messages came back marked as redelivered — under milestone 14's split,
against the abandonment count rather than the backout count, since nobody reported a failure — which
is the ordinary lapsed-lease path and the one that ends at the dead letter queue.

### How an AMQP message lives in an RelayMQ queue

An RelayMQ message is a body and a map of string to string. An AMQP message is a sequence of
described sections over a type system. Something has to give, and there are two honest answers:
keep the sender's bytes and hand them back unchanged, which loses nothing but leaves a native
consumer holding an opaque blob; or project the message into the map, which keeps the queue readable
by every client but comes back subtly different when the shape does not fit.

So the message decides. One that fits the projection **exactly** is projected — body pulled out,
application properties flattened into the map under their own names, AMQP's own fields under an
`amqp.` prefix — and a native consumer or the administration CLI reads it as ordinary text. Anything
else is stored as its encoding and marked, and is readable only over AMQP.

```
$ relaymq-admin get ORDERS                 # a message sent by qpid-jms
message 1 on ORDERS (priority 4, redelivered 0 time(s))
order-1
```

A property's AMQP type is recorded separately, in one `amqp.types` field, so the map holds
`retries=3` for a human and the AMQP side still gives back an `int` where an `int` was sent — qpid-jms
checks, and a widened property is a `MessageFormatException` at the client. The shapes that send a
message down the byte-for-byte path are: a footer, delivery annotations, an `amqp-sequence` body,
more than one kind of body section, a map-, list- or array-valued property, and a property named
like one of the broker's own fields.

A header's `ttl` is 32 bits of milliseconds, a little over seven weeks, and a message from another
protocol can have longer to live than that. Then the field is left out and not cut down to what fits:
a receiver may count a `ttl` for itself, or pass the message on with it, and told less than the truth
it would throw away a message this broker holds to be live.

The test of a projection is not that it round-trips something. It is that it round-trips byte for
byte what the peer sent, or declines — because a projection that is *nearly* right is how a footer
checksum comes to fail at the far end of a chain of three brokers, with nothing in any log to say
which one did it.

### A disposition is a promise about a disk

A transfer is answered with a disposition, and `accepted` in that disposition means one thing: the
broker has the message. Milestone 19 moved *when* that frame is written without moving what it says.
The transfer is taken, the record appended, the thread given back, and the disposition written by
whichever thread the force released — a few hundred microseconds later and on the other side of an
`fsync`, which is the only side on which the word is true.

In a cluster, or with `--minimum-replicas`, the promise is about the replicas' disks too, and the
frame waits for those as well: see [Write concern](#write-concern).

Nothing a client can see distinguishes that from a broker which answers first and writes afterwards,
until it is killed. So the tests for it drive a connection frame by frame through the `Output` it was
built to be given, hold the continuations in a queue they run by hand, and look inside the window:
the transfer is taken, `writesInFlight` is 1, the queue is still empty, and **no disposition has been
written**. Then the continuation runs and all three change together.

All seven of the listener's writes are now converted — six in milestone 19 and the rejection in 21.
Four things about them are worth stating:

- **A range is answered once.** A receiver may settle fifty deliveries in one disposition, and the
  reply is one frame however many of them had to reach the disk. The waits are collected and
  `allOf`-ed, and the frame is written when the last one lands. One continuation per frame, not per
  delivery — otherwise a client settling its prefetch would be answered fifty times.
- **The branches that force nothing keep the timing they had.** A `released` outcome writes nothing
  at all; an acknowledgement inside a transaction is made durable by the commit and has nothing of
  its own to wait for. Both are answered inline, on the frame's own thread, with no hand-off. The
  code asks the futures whether they are already done rather than tracking which branch it took.
- **A rejection's record goes down before the message goes back.** A `released` outcome and a
  `rejected` one look alike on the wire and are opposites here: a release writes nothing, and a
  rejection writes the backout count that decides when this message is poison. Reverse the order and
  a message redelivered after a crash has lost the attempt that failed — and the message a crash
  redelivers is, by definition, the one that crashed the consumer. The same wait covers a rejection
  that ends in a dead-letter move instead of a requeue: that writes three records under an internal
  transaction, and the wait is for the commit record closing it, so the move stays all-or-nothing.
- **A claim can be given up from the moment its put is written, not from when it is filed.** This is the
  bug the conversion introduced and the one the mutation testing found. A sender does not have to wait
  for a disposition before giving up a delivery tag it no longer cares about, so the frame that releases
  the claim can arrive *inside* the window — before the claim exists. Settling a claim the broker
  does not hold yet did nothing at all, so the claim was left behind: pinning its log record and
  burning its tag for the life of the link. Until 0.3.2 the connection remembered such a settlement and
  made it when the record was applied, which was too late in three ways. A new message under the same
  tag could arrive first and be answered as a resend, accepted and stored nowhere. Or it was written
  first, and the settlement that followed was then of the wrong one. Or the connection had gone, and
  nobody made it. The queue manager now knows of a claim while its put is at the disk. It tells nobody of
  it, since the message is not yet known to be safe, but gives it up at once and logs that behind the
  put, so that the next message under the tag comes after both.

### Security is the same gate

The AMQP listener reaches the same queues through the same `Authenticator` and the same
`AccessPolicy`, with the same audit log. Adding a protocol is the classic way to add a security
hole — the new listener reaches the same data and nobody checks that it reaches it through the same
gate — so every rule in [Security](#security) has an AMQP test of its own.

- **Nothing before the login, and one login.** A frame that arrives before the AMQP header has been
  accepted ends the connection with `amqp:not-allowed` and a line in the audit log. In 0.1.0 and
  0.1.1 it was acted on: a peer that left the login out was given a session and a place in the
  connection count, and could tell from the answers which queues exist, although not read or write
  one. And a peer that wrote two hundred logins at once had two hundred passwords checked, where it
  now has one.
- **SASL**, with `PLAIN` and `ANONYMOUS`. `PLAIN` is **not offered** unless the connection is
  encrypted or an operator passed `--insecure-allow-plaintext-passwords`: the mechanism list is the
  only thing a client consults before putting a password on the wire.
- A client that skips the SASL layer on a broker with a user store is answered with the SASL
  protocol header and disconnected, which is how it learns it must authenticate. Answering with the
  AMQP header and then refusing every attach would be the same refusal with no explanation.
- A wrong password and an unknown user get **the same** `sasl-outcome`, and the real reason goes to
  the audit log only. A client that can tell them apart can enumerate accounts.
- **`attach` is where a link is authorized, and not the last time.** A source needs `consume` on the
  queue, a target needs `put`, and the same is asked again before each message in either direction and
  before each settlement. Up to 0.3.2 it was asked once, so a policy that had been changed and reloaded
  did nothing about a link that was open. A link whose right has gone is closed at its next use with
  `amqp:unauthorized-access`, what it was sent goes back on the queue, and the rest of the connection
  carries on. The producer's message is rejected first, since the link is the only answer one that sends
  settled can be given, and what it sent before that has its own answers before it hears of the link: told
  the other way round, a client takes the lot for refused and sends it again. What it says it is finished
  with still counts until it has heard. Asking at each use, and not going through the open links when the policy is
  reloaded, leaves no moment in which a link could be missed; it costs the few rules a native client
  pays for at every command. A refusal is an `attach` with a null terminus followed by a `detach` carrying
  `amqp:unauthorized-access` and the reason — the AMQP way of saying no to one link without
  destroying the connection. The permission is looked at before the queue is, so a name somebody may
  not use is refused the same whether or not there is a queue behind it. Up to 0.3.1 it was the other
  way round, and the answers told anybody who could sign in which queues exist. Opening the queue of a
  subscription by its own name takes a rule for that name and one for the topic it holds, and with the
  first alone it is answered for as a queue that is not there.
- **A container id and a link name prove nothing.** They are whatever a client says they are, and
  messages are found again by them: those of a durable subscription, and the deliveries kept for
  [a consumer that asked to be waited for](#the-consuming-direction-a-consumer-that-asks-to-be-waited-for).
  Up to 0.3.1 the check was of the address in the attach, and what the names then found was handed over
  whatever it was: a client allowed one topic, giving the names of a subscription to another, was sent
  that one's messages. Now the subscription that is found has its own topic checked. If the client
  recalled it by name alone, as JMS's `unsubscribe` does, a refusal is the same as for a subscription
  that is not there. If it asked for a topic it may read, it is told that the names are in use, which
  cannot be hidden, and not what for. The topic goes to the audit log. Deliveries are kept for the user
  and the queue or topic as well as for the names, and so is
  [what a producer has open](#link-recovery-which-is-how-a-resend-stops-being-a-duplicate).
- The authorization identity in a `PLAIN` response is ignored rather than honoured. Honouring it
  would be letting one account act as another, which this broker has no notion of; treating it as
  the user name would let a client choose which account its password was checked against.
- TLS comes from the same `SecurityConfig`, so a broker configured for TLS is encrypted on both
  ports. `AMQP 2.1.0.0` — TLS negotiated *inside* AMQP — is refused with an explanation pointing at
  the TLS listener, rather than half-implemented.

### What is deliberately not supported

Each of these is **refused with a reason**, not ignored. A client told its request succeeded will
act as though it did.

- **Distributed transactions, over AMQP.** A `declare` carrying a `global-id` is refused with
  `amqp:not-implemented`, and the broker offers `amqp:local-transactions` and neither
  `amqp:multi-txns-per-ssn` nor `amqp:multi-ssns-per-txn`. Enlisting in a two-phase transaction and
  silently getting a local one is worse than being told no: the client's other resource manager
  would commit against a promise this broker never made. The broker itself now does two-phase commit
  — see [Distributed transactions](#distributed-transactions) — so what is missing here is the
  mapping from AMQP's distributed `declare` onto it, which is the next milestone, and until it exists
  the refusal is still the honest answer.
- **Dynamic nodes.** `dynamic: true` asks the broker to create a node and name it. Refused with
  `amqp:not-implemented`, because attaching it would hand back a link to a queue that does not
  exist. Define the queue first.
- **Durable unsettled state on a link this broker sends on.** A consumer's deliveries are kept for
  it across a dropped connection when its source asks, and resumed under the same tags — see
  [The consuming direction](#the-consuming-direction-a-consumer-that-asks-to-be-waited-for) — but
  nothing about that survives the broker restarting, and a source asking for `durable: 2` is answered
  with `durable: 1` to say so. The *sending* direction — a client producing into this broker — does
  recover across a restart, durably. The asymmetry is deliberate and the reasoning is below.
- **Filters other than the JMS selector.** The `apache.org:selector-filter:string` filter is
  honoured and applied on delivery; see [Message selectors](#message-selectors). Any other filter is
  **dropped from the echoed source** rather than returned unchanged, which is how AMQP has a sender
  report which filters it actually applied. Echoing one it ignored — which is what this broker did
  before there were selectors at all — tells a receiver its filter is in force when it is not.
- **SASL mechanisms beyond `PLAIN` and `ANONYMOUS`.**
- **A delivery claim on a publication.** A transfer to a queue can carry a delivery tag that makes a
  resend after a failure idempotent — see
  [Link recovery](#link-recovery-which-is-how-a-resend-stops-being-a-duplicate) — and a transfer to a
  *topic* cannot. A publication is one record naming the ids it created, and the claim index keys a
  tag to one message id. So an AMQP topic sender gets at-least-once with no resend check: a publisher
  that resends after an uncertain failure may fan the message out twice. Its link may still settle in
  two phases; it is told of nothing open, and what it sends is never taken for a resend. A publication carrying an
  application-level identifier that subscribers de-duplicate on is the answer for now.

### The frame details that bite

Two pieces of the specification are easy to implement in a way that passes every test and then
fails against one real peer.

- **`DOFF` is a word count, not a byte offset, and there may be an extended header.** A decoder that
  assumes the body begins at byte 8 works against every peer that sends no extended header, which is
  almost all of them, and then reads one peer's padding as a frame. `AmqpFramingTest` sends one.
- **Every type has several legal encodings and a peer picks whichever is shortest.** A `uint` of
  zero is one byte; of 200, two; of 70,000, five. A decoder that only accepts the encodings its own
  writer produces passes its whole test suite. `AmqpCodecTest` weighs reading over writing for
  exactly this reason, and accepts a signed integer where a `uint` was expected, a string where a
  symbol was, and a bare value where a `multiple` was.

## Message selectors

A selector is a conditional expression over a message's properties, handed to the broker by a
consumer, which then receives only the messages it matches:

```java
// JMS
MessageConsumer urgent = session.createConsumer(queue, "region IN ('EU', 'UK') AND retries > 2");

// the native client
client.receive("ORDERS", Duration.ofSeconds(30), "region = 'EU'");
```

The language is the SQL-92 subset the Jakarta Messaging specification defines: comparison
(`=`, `<>`, `<`, `<=`, `>`, `>=`), `AND`/`OR`/`NOT`, `BETWEEN`, `IN`, `LIKE` with `%`, `_` and
`ESCAPE`, `IS NULL`, arithmetic, and brackets. Keywords are case-insensitive; property names are
not. The header fields `JMSPriority`, `JMSTimestamp`, `JMSExpiration`, `JMSDeliveryMode`,
`JMSRedelivered`, `JMSMessageID`, `JMSCorrelationID` and `JMSType` may be named alongside properties.

The first six of those are answered from the broker's own header, which every client has whether it
speaks JMS or not. The last two are answered from the property of that name, because the JMS provider
stores them there — so they work for a JMS sender and, for a native or AMQP sender, only if it sets a
property called `JMSCorrelationID` itself. That is a consequence of where those two fields live and
not a rule, and it is stated here because the alternative — a native client whose `JMSType` selector
is quietly always unknown — is the kind of thing that is found late.

### Three answers, and only one of them delivers

Evaluating a selector gives **true, false, or unknown**, and only true selects a message. This is
SQL's three-valued logic and it is the part that surprises people, so it is worth being plain about.

A comparison that mentions a property the message has not got is *unknown*, not false. The difference
shows the moment somebody writes `NOT`:

| Message | `region = 'EU'` | `NOT (region = 'EU')` | `region IS NULL` |
|---|---|---|---|
| `region='EU'` | **true** | false | false |
| `region='US'` | false | **true** | false |
| no `region` at all | unknown | unknown | **true** |

So two consumers, one asking for `region = 'EU'` and one asking for `NOT (region = 'EU')`, do **not**
between them drain the queue: a message with no region answers neither and stays put. That looks like
a bug and is the specification's rule, and the alternative is worse — treating absent as false would
make those two selectors *overlap*, and the message would go to both. `IS NULL` is how such messages
are reached, and it is the one test that is never unknown.

A comparison between two values of **unlike type** is a different case, and here the specification
says *false* rather than unknown — which is what makes `NumberOfOrders > 1` false for a string
property rather than coerced. See [A property carries its type](#a-property-carries-its-type).

### What a selector does to ordering and to leases

**Nothing, beyond choosing which message is taken.** The ready set is walked in the delivery order it
is already kept in — priority, then arrival — and the first match is taken. Among matching messages
the order is exactly what it would have been without a selector. A selector can skip; it cannot
reorder.

A message a selector passed over is left **untouched**: not leased, not counted as delivered, its
redelivery and abandonment counts not advanced. A consumer's selector is not a claim, and it leaves
no trace on a message it declined. That is what lets several consumers with different selectors read
one queue without any of them knowing about the others.

A message that *no* consumer's selector matches therefore stays ready indefinitely. That is the
feature and not a leak — it is waiting for a consumer that wants it — and it is why a queue's depth
can stay high while every connected consumer sees nothing. Such a message still **expires on time**:
expiry is swept before the selector is consulted and does not consult it.

### What it costs

A scan, bounded by the ready depth. No selector takes the first message without evaluating anything;
a selector that most messages match stops within a few. The expensive case is a selector almost
nothing matches on a deep queue, which walks the whole of it on every poll and finds nothing — so the
cost is paid per *unsuccessful* get, by the consumer that asked for something rare.

`relaymq_selector_scanned_messages_total` counts it. Divided into the deliveries, it says how far the
average get had to look; far above one means consumers are asking for something the queues mostly
have not got, and the broker is walking them to say so.

There are no per-selector indexes or sub-queues. A message can match any number of selectors, so an
index would be a set per message rather than a bucket, and the scan is honest about what it costs
while an index would be a second structure to keep in step with the queue.

### A malformed selector fails where it was written

A selector is parsed by the client as well as by the broker. JMS requires `createConsumer` to throw
`InvalidSelectorException` for a selector it cannot parse, and a consumer that instead learned about
it on its first receive — or worse, simply received nothing — would be far harder to diagnose. The
refusal names the character the parser stopped at.

The broker parses the text again on arrival regardless: a client's word about its own input is not
evidence. Its refusal carries `RelayMQ-INVALID_SELECTOR`, which is the code the JMS layer turns back
into `InvalidSelectorException`, and the connection stays up.

Two things are refused that SQL would merely find never-true, because being told is more useful:
`x = NULL`, which is how people write `x IS NULL` and which can never be satisfied, and a chained
comparison like `1 < n < 5`, which has no defined meaning.

### Parsed once, matched many

A selector arrives as text on **every** get, because the protocol is deliberately stateless about
consumers: a get says everything about itself, so a client that reconnects needs no re-establishment
and the broker has no per-consumer state to lose. The cost of that is the same string arriving
thousands of times a second, and parsing is far dearer than matching, so the broker keeps the last
few hundred compiled.

That cache is **bounded**, because its keys are text a client chose: a loop sending `n = 1`,
`n = 2`, `n = 3` would otherwise be a client-controlled allocation. Parse failures are not cached at
all — they are rare, cheap to repeat, and caching them would let a client fill the cache with
rubbish as easily as with selectors, which is the thing the bound exists to prevent.

### One consumer with a rare selector must not starve the queue behind it

Parked requests needed a change that is invisible until selectors exist. When a message arrives, the
broker offers it to the consumers waiting on that queue, oldest first, and it used to stop at the
first consumer it could not serve — correctly, because without selectors a consumer that could not be
given a message meant the queue was empty, so nobody else could be served either.

A selector breaks that reasoning. The oldest consumer may be waiting for something the queue has not
got while the next one along is waiting for something sitting at the head of it. So a waiter whose
*selector* matched nothing is now stepped over and left parked, and only a waiter with **no**
selector finding nothing ends the round — that one does still mean the queue is empty.
`SelectorIntegrationTest` parks a consumer asking for `region = 'MARS'` ahead of one asking for
`region = 'EU'` and then sends an `EU` message.

### On each protocol

| | How a selector is given | Notes |
|---|---|---|
| Native client | `get`/`receive` take one | Parsed client-side first; sent with every request |
| JMS | `createConsumer(destination, selector)` | `getMessageSelector()` reports it; a blank selector is no selector and reports `null` |
| AMQP 1.0 | the `apache.org:selector-filter:string` filter on attach | Applied on delivery; a malformed one refuses the attach with `amqp:invalid-field` |

The AMQP side also fixed something that predates selectors: the broker used to echo a receiver's
filter back **unchanged** while applying none of it, which tells a receiver its filter is in force
when it is not — and a receiver that believes that reads the messages it is shown as though they were
all there are. The echoed source now carries only the filters actually applied, which is how AMQP has
a sender say so, and the only filter this broker applies is the selector.

## Topics and publish/subscribe

A queue delivers each message to one consumer. A topic delivers each message to every subscriber
that asked for it. RelayMQ carries both, and the second is built out of the first.

A **topic address** is a path: `orders/eu/new`. A **topic filter** is a path that may use wildcards —
`+` stands for exactly one level and `#` for the rest of the tree, the MQTT and IBM MQ convention:

| Filter | Matches | Does not match |
|---|---|---|
| `orders/eu/new` | `orders/eu/new` | `orders/eu/new/urgent` |
| `orders/+/new` | `orders/eu/new`, `orders/us/new` | `orders/new`, `orders/eu/eu/new` |
| `orders/#` | `orders`, `orders/eu`, `orders/eu/new` | `shipping/eu` |
| `#` | everything not reserved | `$internal/x` |

`orders/#` matching `orders` itself is deliberate and is what the convention says: `#` is "this
subtree", and a subtree includes its own root. Matching is one walk with no backtracking, because the
two wildcards cannot both consume variable numbers of levels — `#` is only ever last.

A first level beginning with `$` is reserved, and **a wildcard does not reach it**: `#` and `+/x` are
delivered nothing published to `$internal/x`, and `$internal/#` is. MQTT has the same rule, and it is
the one the policy language already had: `consume:*` grants no name beginning with `$`, so a filter that
took those addresses in would hand over what the rule behind it does not. A rule for such a name is
matched only as it is written, so a subscription to `$internal/#` takes one that says `$internal/#`, and
`$internal/*` covers nothing.

A wildcard is legal in a **subscription** and refused in a **publication**. Publishing to
`orders/+/new` has no meaning the broker could pick: it would have to invent the level. The refusal
is `INVALID_TOPIC` natively, `amqp:invalid-field` over AMQP, and a `JMSException` from the JMS
producer — raised when the destination is read, never during routing.

### A subscription is a queue

This is the decision the whole feature rests on, so it is worth stating plainly: a subscription is
backed by an ordinary RelayMQ queue named `RelayMQ.SUB.<subscription>`, and a publication is fanned
out by putting one copy into each matching subscription's queue.

What JMS requires of a durable subscriber is, item by item, what a queue already is: its own
acknowledgement state, its own redelivery and abandonment counts, its own lease and visibility
timeout, its own depth, its own selector, its own dead-letter destiny. Building subscriptions any
other way — one stored copy with a cursor or a reference count per subscriber — means reinventing
every one of those as per-(message, subscription) state that has to be logged, recovered, replicated,
pruned and reported. Not one of the thirty-odd guarantees above would carry over; each would have to
be re-established, and the tests that pin them down would have to be written twice.

It is also what the products do. IBM MQ delivers a publication into each subscription's destination
queue. Artemis binds one queue per subscription to a multicast address. RabbitMQ routes an exchange
into however many queues are bound to it. The shape is not a coincidence: it is what you get when
pub/sub has to inherit a queue's durability rather than imitate it.

So everything already written about queues is true of subscriptions without a word of it being
restated — leases, backout counts, priority, expiry, paged bodies, pruning, replication, the
administration CLI, the metrics. `RelayMQ.SUB.` is reserved: `defineQueue` refuses it, so no
application can define a queue that a subscription would later collide with.

What is *not* true of an ordinary queue is that its messages came from its topic, and that has to be
kept. A subscriber believes the topic a copy says it was published to, so nothing else may put one
there: a `put` to a subscription's queue is refused whatever the policy says, on both protocols, and so
is naming one as a dead letter queue. The queue also goes with its subscription and not before it —
`delete` on it is refused and says to unsubscribe, because a subscription whose queue has gone would
fail every publication that matched it. A setting of that kind in a log an earlier release wrote still
loads and is still followed. If it names a subscription that has gone, the dead letters make a queue of
that name, and nobody can subscribe under it while they are there. Once it is drained a durable
subscription would take it over, and with it whatever is dead-lettered next. So delete it, and delete the
queue that has the setting, once that is empty, and define it again with an ordinary dead letter queue.

### One record, however wide the fan-out

A publication is **one** `Publish` log record. It carries the body once, and an explicit fan-out
list of (subscription, message id) pairs:

```
Publish{ txnId, topic, priority, enqueueTime, expiryTime, properties, body,
         fanout = [ (orders-eu, 4711), (audit, 4712), (eu-high-value, 4713) ] }
```

Two things follow, and both are the reason it is one record rather than N puts.

**Fan-out is atomic because one record cannot be half written.** A record is framed with its own
length and CRC32C; replay either reads all of it or truncates at it. There is no state in which three
subscriptions have the message and two do not — which is exactly the argument this codebase already
makes for putting a delivery claim inside its put record rather than beside it. N separate puts would
need a transaction to get the same property, and an internal transaction per publication is three
extra records and a force.

**The fan-out is written down rather than recomputed.** Recovery reads which subscriptions got a copy
instead of re-running the matcher and the selector engine over the subscription set as it stands
*now*. That matters for three reasons: a subscription created after the publication must not acquire
a message published before it existed; a selector's semantics must not have to stay bit-identical for
as long as the oldest log segment lives; and a follower's log is byte-identical to its leader's by
construction, which is what replication here depends on — the follower replays the leader's fan-out,
it does not decide its own.

The copies share the body. Each copy's `bodyLocation` points at the one record, so N durable
subscribers cost N message headers and one body, not N bodies. A publication that no subscription
matches is **not written at all**: `publicationsDiscarded` counts it, the publisher is told
`delivered: 0`, and the log gets nothing. A topic with no subscribers is free.

### The selector is applied at fan-out, not at get

A subscription may carry a selector, and it is evaluated **once, when the copy would be made**. A
copy is created only for a subscription whose selector the message satisfies.

This is the opposite of a queue consumer's selector, which is evaluated on every `get` against
whatever is ready. The reason is the shape of the data: a durable subscriber that is offline for a
week with a narrow selector would otherwise come back to a queue of a hundred thousand messages it
will never take, and would then scan all of them on every attempt. Filtering at fan-out means its
queue only ever holds messages it wants, `relaymq_selector_scanned_messages_total` stays at zero for
it, and the depth metric means what it looks like it means. The cost of the selector is paid once per
publication per subscription instead of once per attempt per ready message.

A consequence worth knowing: changing a subscription's selector does not re-filter what is already
on its queue, and cannot. The messages were selected by the old predicate; the broker has no record
of a message it declined to copy. A conflicting resubscribe is therefore **refused**
(`SUBSCRIPTION_ERROR`) rather than silently applied — an identical one is idempotent.

### Durable and non-durable

| | Durable | Non-durable |
|---|---|---|
| Survives a broker restart | yes | no |
| Accumulates while nobody is listening | yes | over AMQP, no; otherwise yes, until the broker restarts |
| Backing queue | persistent | non-persistent |
| Log records written | `SubscriptionCreate`, then one `Publish` per publication | none |
| Removed by | `unsubscribe` | `unsubscribe`; over AMQP, its link ending in any way; in JMS, the last consumer that a connection has on it closing |

A publication that matches **only** non-durable subscriptions writes no bytes: the fan-out list is
empty, so there is no record to write, and the copies are enqueued straight into memory. A
publication that matches both writes a record naming only the durable ones, and replay therefore
reconstructs only those — which is what "non-durable" has to mean.

Over AMQP a non-durable subscription belongs to one link, so it ends with it, however that comes about:
a detach, the end of the session, a closed connection or a dropped one. Up to 0.3.2 only a clean detach
removed it, and one left behind went on collecting copies in memory with nobody able to read them. It
stops taking publications at once; its queue goes when the last delivery from it is settled, and until
then is to be found by nobody but whoever has that delivery, because the topic a right to it would be
checked against has gone. Each attach
has a subscription of its own, numbered, because the next link of that name may be to another topic, and
what came back from the last one would be delivered to it. A native
client's belongs to a name and not to a connection, since several consumers may share it, so there an
application that dies without unsubscribing still leaves its subscription until the broker restarts.

`SubscriptionCreate` and `SubscriptionDelete` are auto-committed records, and log pruning re-states
every durable subscription at the new base, exactly as it re-states queue definitions: a pruned log
is a snapshot and a tail, and the snapshot has to include which subscriptions exist.

### On the wire

Three commands and two responses:

| Frame | Carries |
|---|---|
| `Publish` (`0x17`) | topic, priority, time to live, transaction id, typed properties, body |
| `Published` (`0x94`) | `delivered` — how many subscriptions got a copy; `0` is a success |
| `Subscribe` (`0x18`) | name, topic filter, selector, durable |
| `Subscribed` (`0x95`) | the subscription name and its backing queue name |
| `Unsubscribe` (`0x19`) | name |

`Subscribed` returns the queue name because a consumer then uses the ordinary `Get`, `Ack`, `Nack`
and `Release` commands against it. There is no separate delivery path for topics, and a subscriber is
a consumer of a queue in every respect — which is the whole point of the design and the reason this
milestone added no delivery code at all.

A publication can be transactional. `Publish` carries a transaction id, and a publication inside a
transaction becomes visible to subscribers when that transaction commits, along with everything else
in it. A rolled-back publication reaches nobody.

### What a subscriber is allowed to do

Authorization is the same gate as for every other command, but it is applied against the **topic
filter**, not against `RelayMQ.SUB.<name>`. A policy granting `consume` on `orders/*` lets a
principal subscribe to `orders/eu` and to `orders/+/new`; it does not need, and should not be given, a
rule naming the internal queue. The subject a permission check sees is resolved from the subscription when the queue
is a subscription queue, so `RelayMQ.SUB.*` never appears in a policy file. The one exception is an AMQP
client that opens such a queue by its own name instead of attaching to the topic, which none has a
reason to do: that takes a rule for the name as well.

**`orders/#` takes in `orders`, and so needs the right to it.** The filter's text begins with `orders/`, so
the rule `orders/*` covers the text, and up to 0.3.2 that was all that was asked: somebody allowed
everything *below* `orders` could read what was published to `orders` itself. A subscription to
`orders/#` now takes a rule for both, or one that is written `orders/#`, which says what it means:

```
subscriber:orders/#:consume
```

A subscription made without that keeps its messages and is refused until the rule is there. The refusal to
subscribe names what is missing. A get from its queue is told only of the queue, and `unsubscribe` that there
is no such subscription, for the reason that comes next; the audit log names the topic for all three.

**A subscription somebody may not have is answered for as one that is not there**, by `unsubscribe` and by
everything that names its queue, on both protocols, and the audit log has the difference. The name is
often a client id, and an answer that differed would say whether it is in use. What that answer *is*
depends on the rules for the queue's own name: without one it is "not authorized", which every such name
gets, and with one, such as `*`, it is "no such queue". A put asks about the name alone and never looks. Subscribing under a name somebody else has cannot be answered
that way, because it cannot succeed; it says that the name is taken, and what it is taken for only to
somebody who could read that topic.

### Two properties the broker adds

Every delivered copy carries two string properties the broker sets:

- `RELAYMQ_Topic` — the address it was published to, the concrete one, never a filter. A subscriber
  to `orders/#` needs this to know whether a message was an order from the EU or from the US.
- `RELAYMQ_Subscription` — which subscription this copy belongs to.

Both are selectable, so a consumer can select on the topic a message arrived on. In JMS,
`RELAYMQ_Topic` is also what `getJMSDestination()` reports: a subscriber gets back the topic it was
published to, not the queue the broker stored it in.

### In JMS

The JMS mapping is the reason several of the choices above are what they are, because JMS is where
subscriptions get complicated. A subscription's broker-wide name is composed:

```
<kind>|<client id>|<subscriber name>
```

with `kind` one of `durable`, `shared-durable`, `shared` or `transient`. The composition is what makes
the JMS rules fall out instead of having to be enforced: an unshared durable subscriber and a shared
durable subscriber with the same name are different subscriptions because the specification says they
are, and a durable subscription is scoped to the client identifier because the specification says
that too. A client id or a subscriber name containing `|` is refused, since it would let one
application name another's subscription.

`createDurableConsumer` and the pre-2.0 `createDurableSubscriber` reach the same subscription, which
is what an application migrating between the two versions needs. `createSharedDurableConsumer`
reaches a different one, and two consumers on it split the messages between them — which a queue
does for free. `createConsumer(Topic)` makes an auto-named transient subscription that goes away with
the consumer.

Two refusals are worth naming. A second consumer on an **unshared** subscription is refused, as the
specification requires — but only within this JVM; see [Known limits](#known-limits). And `noLocal`
is refused rather than ignored: the broker does not record which connection published a message, so
excluding a connection's own publications is something this provider cannot do, and a subscriber told
it got `noLocal` would be wrong about every message it then sees.

`unsubscribe` is refused while a consumer of that subscription is still attached, as the
specification requires.

### In AMQP

A terminus is a topic when it carries the `topic` capability, which is how Qpid's JMS client — and
the AMQP JMS mapping generally — says "this address is a topic and not a queue". A receiver attaching
to one gets a subscription created for it; a sender attaching to one publishes. A receiver's
`apache.org:selector-filter:string` becomes the *subscription's* selector rather than the link's, so
it is applied at fan-out like any other.

Durable subscriptions follow the mapping rather than this broker's own idea of one:

- An attach whose source asks for `durable: 2` and `expiry-policy: never` names a durable
  subscription, keyed by the container id and the link name.
- A client that has forgotten everything but its link name re-attaches with **no source address**;
  the broker answers with the terminus it holds, which is how the subscription is found again.
- An attach with **no source element at all**, followed by a detach with `closed: true`, is how AMQP
  spells `unsubscribe` — the link exists in order to be closed. The subscription is removed on the
  close, and not on a detach that merely suspends, because AMQP gives a client the right to change
  its mind.

That last one is not obvious from the specification and cost this milestone a diagnostic print to
find: one `createDurableConsumer` sends two attaches, and the second carries a null source.

## Distributed transactions

A transaction that spans this broker and something else — a database, a second broker, another
RelayMQ — cannot be decided by either side alone. Either both commit or neither does, and the only
way to get that is for somebody else to decide: a transaction manager asks each resource whether it
*could* commit, and then tells each one what actually happened. This is two-phase commit, and the
broker's half of it is three operations and one new log record.

```java
try (ClientTransaction txn = client.beginTransaction()) {
    RelayMqMessage order = client.get("ORDERS").orElseThrow();
    txn.acknowledge(order);
    txn.put("SHIPPING", shipmentFor(order));

    // Phase one. After this returns, the broker will not decide this transaction's outcome.
    txn.prepare(branch);
}

// Phase two, possibly from another connection, possibly after either end has restarted.
client.commitPrepared(branch);
```

### What `prepare` promises, and what it costs

`prepare` answers one question: *if you tell me to commit, can I?* Answering yes is a promise the
broker cannot take back. From that moment the transaction is **in doubt**, and nothing ends it except
a commit or a rollback naming its branch. Not a dropped connection, not a client that never comes
back, not `kill -9`, not an idle week. A broker that could lose a prepared transaction would be a
broker whose "yes" meant nothing, and the transaction manager that believed it would have committed
the database's half of a transaction this broker then discarded.

Four things follow, and each of them is a cost somewhere:

**The record is forced before the answer leaves.** Exactly as a commit is. A transaction manager told
"prepared" may immediately commit another resource manager's branch on the strength of it, so the
promise has to be on the disk first. A prepare therefore costs the same `fsync` a commit costs, and a
distributed transaction costs two of them where a local one costs one. Where there are replicas to
wait for, it is on those first as well. A prepare they did not have in time is answered
`NOT_REPLICATED` and leaves the branch in doubt, as the message says: it was prepared here, and only
a commit or a rollback naming it ends that.

**The name is taken before the record is written.** The broker's lock is let go of for the length of
that force, and the branch used to be registered only after it. A second transaction prepared under
the same name meanwhile was told "prepared" as well; the name then led to whichever finished last, and
the other held its messages with nobody able to say how it ended. The name is now reserved first, a
second asker is refused at once, and it is given back if the disk refuses the record. Until the force
is done the branch is neither listed nor resolvable, because nothing has been promised yet. The
refusal carries the number of the transaction that has the name, found under the same lock, for the
audit log and not for the client. Asked for afterwards there was no answer, because a prepare still at
the disk is not listed.

**The acknowledged messages come out of circulation.** An acknowledgement inside an *open*
transaction leaves its message in flight under the lease of the consumer that acknowledged it, and a
lease can lapse: the message goes back to the ready set, another consumer can be handed it, and the
eventual commit discards it from wherever it ended up. For a local transaction that race has a
visible outcome and no promise attached. Once the broker has answered "prepared" it cannot allow it,
so the message is **reserved** — held with no deadline, invisible to `get`, untouched by the lease
sweeper and by the poison-message sweeper, until the outcome arrives. `MessageQueue.reserve` is that,
and the thing it deliberately is not is a lease with a deadline far in the future, which is the same
idea with a bug in it: the sweeper would eventually reclaim a message the broker has promised away.

A reservation *is* an in-flight message, just one with no consumer, which is why
`MessageQueue.isInFlight` sees it. That is not a detail. `beginRollback` returns only the messages a
transaction holds that are still in flight, so a reservation invisible there would make a rollback
*silently drop* the messages it was meant to hand back — the exact failure two-phase commit exists to
prevent, reached through the rollback path instead of the commit path.

**The transaction leaves its session.** A departing client has every transaction it owned rolled
back, promptly, so its messages do not sit invisible for the length of a visibility timeout. A
prepared transaction must survive its client going away — that is the promise — so `prepare` takes it
out of the session's hands. Its acknowledged messages leave the session's lease set with it: the
broker is holding them now. The same rule is enforced in the core rather than only at the wire
layer, because a shutdown, a step-down and a disconnect all reach for the same "roll back what is
open" loop, and only one of the three goes through a session.

### Recovery is the point

A prepare record is the only record in this log whose *absence* and whose presence both mean
something durable. Replay buffers a transaction's records as it walks the log, exactly as it always
did; at the end of the log an open transaction's buffer is thrown away, because no commit record
means its client was never told it committed. A prepared one is not. It is rebuilt as the thing it
was — its puts back in the transaction, unenqueued and pinned, its acknowledged messages reserved
again — registered under its original transaction id, and put back in doubt under its branch name.

That is what a *leader* does when it reaches the end of its log. For a follower the end of its log is only
where the leader's had got to, and [it decides nothing](#a-follower-decides-nothing).

The broker says so on the way up, because it is something an operator has to act on:

```
recovered 4 message(s) across 2 queue(s) from 12 log record(s)
recovered 1 prepared transaction(s) still in doubt; they hold messages until resolved
```

Rebuilding it *as an ordinary transaction* is deliberate: the commit and rollback paths need no idea
that a restart happened in the middle, and a prepared transaction resolved an hour after the broker
that prepared it died goes through the same code as one resolved a millisecond after. Three things
are easy to get wrong here and each has a test of its own:

- its records must stay pinned, or a prune between the prepare and the commit takes away the put the
  commit was going to apply;
- its message ids must advance the broker's counter, even though no queue ever saw them, or the next
  put reuses one and two different messages share an id;
- its acknowledged messages must be reserved again on the way back, or the first lease sweep hands a
  promised message to somebody else.

Failover inherits the doubt too. A replica buffers a prepare like any other transactional record, and
a promotion — which drops every *open* transaction the previous leader left behind — leaves the
prepared ones exactly where they are. Whoever leads next owes the same answers. A replica lists the
branches it holds, and sends whoever tries to end one to the leader.

### Resolving one

A branch is named by an X/Open `Xid`: a format identifier and two byte strings, a global transaction
id shared by every branch of one distributed transaction and a branch qualifier that distinguishes
this broker's branch from the database's. Both are at most 64 bytes, which is XA's limit and not this
broker's choice. It is a value with real equality, not a record — a record holding `byte[]` compares
by array identity, and a transaction manager asking to commit the branch it prepared would be told
there is no such branch.

An operator sees and types the canonical form, `formatId:globalHex:branchHex`:

```
$ relaymq-admin transactions
BRANCH                                       FORMAT  GLOBAL TRANSACTION
-------------------------------------------  ------  ------------------
131077:4d3f8c21...:72656c61796d712d31         131077  4d3f8c21...
131077:4d3f8c21...:72656c61796d712d32         131077  4d3f8c21...

$ relaymq-admin commit-prepared 131077:4d3f8c21...:72656c61796d712d31
committed 131077:4d3f8c21...:72656c61796d712d31
```

Hex rather than base64, and never abbreviated in any listing, because of what those two rows are: two
branches of the *same* global transaction, differing only at the end. Resolving the wrong one because
a table shortened it is the one mistake none of these interfaces may help anybody make.

Asking about a branch that is not in doubt is refused, and it is refused with the same answer whether
it was never prepared or was resolved a minute ago. A transaction manager recovering from its own
crash asks about branches it may already have finished, and distinguishing the two would mean keeping
a record of resolved branches for ever in order to describe them differently.

### Who may do which half

| Operation | Who |
|---|---|
| `prepare` | the session that owns the transaction — exactly as `commit` is authorized |
| `commitPrepared` / `rollbackPrepared` | the session that prepared the branch, with no further rights, for as long as it is that branch |
| ... anybody else | `admin` on `$broker` |
| `recover` (the list) | `admin` on `$broker` |

The split matters. Prepare-then-commit on one connection moments apart is the ordinary shape of a
distributed transaction, and making it the privileged operation would put two-phase commit out of
reach of the applications it exists for. Resolving a branch this connection did *not* prepare is
something else: it is recovery — a transaction manager coming back after its own crash, or an
operator unblocking a queue by hand — and it decides the fate of work that belongs to somebody else.
The list of in-doubt branches is privileged for the same reason: it names distributed transactions
other people are in the middle of.

The right goes with the transaction, not with its name. An `Xid` is chosen by the client and may be used
again once its branch is resolved, so a session that remembered only the name could decide a branch
that somebody else had prepared under it since.

Both halves are audited with the branch named, because the question asked after a distributed
transaction goes wrong is who decided what, and when.

### Over the wire, over HTTP, and in the console

The native protocol gains four commands — `PrepareTransaction`, `CommitPrepared`,
`RollbackPrepared`, `PreparedTransactions` — and one response. The branch travels as its three fields
rather than as its text form: the identifier is written to the broker's log and read back by a
transaction manager that may be a different process on a different machine, and a value that has to
survive a text round-trip at every hop is a conversion that can go wrong at every hop.

The administration API adds the read half and the two writes:

```
GET  /api/v1/transactions
POST /api/v1/transactions/{xid}/commit
POST /api/v1/transactions/{xid}/rollback
```

`{xid}` is the canonical text, which needs no escaping to be a path segment but is decoded like every
other segment anyway. A read-only deployment serves the listing and refuses both writes, by the same
rule that governs every other write there.

The console shows a panel for them — branch, format, global transaction, and a Commit and a Roll back
button — and **hides it when there is nothing in doubt**, which is the normal state. A permanently
empty panel is one an operator learns to stop looking at, and this is the opposite of that: when it
has anything in it, every row is a message nobody will ever be offered until a human or a transaction
manager decides something. It is also hidden for a principal without rights over the broker, because
the listing is refused rather than empty for them.

Two figures are new in the monitoring, and both answer the same operational question — *why does this
queue have messages in flight and no consumers?*

- `relaymq_queue_in_doubt` per queue, also `inDoubt` in the API and `IN-DOUBT` in
  `relaymq-admin queues`. Part of `inFlight`, reported separately because nobody is going to
  acknowledge one of these.
- `relaymq_prepared_transactions`, the count of branches in doubt. This one is worth an alert rather
  than a dashboard: anything above zero for long is a distributed transaction nobody finished.

### What is deliberately not here yet

- **No JMS `XAResource` and no AMQP `global-id`.** The durable core is what every other surface maps
  onto, so it is built and tested first; `javax.transaction.xa` and AMQP's distributed `declare` are
  the next milestone. AMQP still refuses a `declare` carrying a `global-id` with
  `amqp:not-implemented`, which is the honest answer until that mapping exists.
- **No heuristic outcomes, and no `forget`.** XA lets a resource manager break a deadlock by deciding
  an in-doubt branch itself and reporting the heuristic afterwards, which the transaction manager then
  `forget`s. This broker never decides on its own — an in-doubt branch waits — so there is no
  heuristic to remember and nothing to forget. An administrator resolving one by hand through the CLI
  or the console *is* the heuristic decision, made by a person with the transaction manager's log in
  front of them, and the audit record is what remembers it.
- **A transaction that logged nothing keeps no promise across a restart.** A transaction touching only
  non-persistent queues writes no records, so it writes no prepare record either, and its branch is
  gone after a restart. That is not a broken promise: the messages it would have committed did not
  survive either, so a branch that came back in doubt would be in doubt over nothing.

## Security

Off by default and loopback-only, because a broker that is unauthenticated *and* reachable is the
combination that matters; either alone is defensible. Turning it on means two files and a
certificate.

```bash
# One line per user. The file never holds a password, only a PBKDF2 hash of one.
relaymq-passwd warehouse producer,consumer \
    >> users.txt

cat > policy.txt <<'RULES'
# role : queue pattern : permissions
producer:ORDERS.*:put
consumer:ORDERS.*:consume,browse
operator:ORDERS.*:admin,put,consume,browse
auditor:ORDERS.*:browse
RULES

relaymq \
    --bind 0.0.0.0 \
    --users users.txt --policy policy.txt \
    --tls-cert server.crt --tls-key server.key
```

### Authentication

A user name and a password, checked against PBKDF2-HMAC-SHA256 with a per-user salt and a cost
stored alongside each hash. The stored cost is what verification uses, so raising the default does
not invalidate the users already in the file.

A password file is a file, and files get copied. Everything here assumes it will one day be in the
wrong hands, so the only question is what a guess costs the person holding it: about a tenth of a
second, rather than the microsecond a plain SHA-256 would cost. Two users who chose the same password
do not look the same in the file, so one cracked entry does not reveal the others.

Three things the broker does that are easy to leave out:

- **An unknown user costs the same as a wrong password.** A missing user is still verified, against a
  hash of a random password generated at startup. Returning early would make unknown users
  measurably faster to refuse, which enumerates user names without guessing a single password.
- **The client is told less than the log is.** `AUTHENTICATION_FAILED` says only "authentication
  failed", identically for an unknown user, a wrong password and a mechanism the broker will not
  honour. The audit log records which it actually was, because that is what an operator needs and
  what an attacker must not have.
- **A password is never printed.** A broker logs the commands it handles, and a record's generated
  `toString` prints every field it has — so `Credentials.Password.toString()` is written by hand and
  redacts. That is the usual route by which passwords reach a log file, and
  `CredentialsTest.passwordIsNeverPrinted` is what holds it shut.

#### Guessing a password

Through 0.2.1 the only thing between a weak password and a patient stranger was the tenth of a second
each guess costs the broker. That is a few million guesses a day for as long as nobody reads the audit
log, and it is the broker's processor they are made on.

Now a user may be wrong five times from one address. After that each further try has to wait, a second
at first and twice as long every time, up to five minutes, and **while it waits no password is looked
at, the right one included**. That is a dozen guesses an hour. Getting it right wipes the slate, an
hour without a failure does too, and so does `reload-security`, since an operator who has just put a
password right should not have to wait to see it work. `--max-login-failures` sets the five, or `off`.

| Asked by | Told |
|---|---|
| Native protocol | `TOO_MANY_ATTEMPTS`, and for how long |
| JMS provider | `JMSSecurityException`, with the same sentence |
| AMQP 1.0 | the SASL outcome `sys-temp`, which has no room for a sentence |
| Admin API and console | `429` with `Retry-After` |

- **It is one count for every port.** The check is in `SecurityConfig.authenticate`, which all of them
  ask, so a guesser stopped on one gains nothing by moving to the next.
- **It counts a user from an address, and not a user.** Counting by user alone is what most login pages
  do, and here it would hand anybody who can reach the port a way to keep an administrator, or the
  application a business runs on, out of its own broker: be wrong on its behalf, every few minutes.
- **An address has a limit of its own**, ten times as high and never under thirty, for somebody who
  tries one common password against every name there is, or guesses at a user whose own logins from
  there keep wiping the slate. It is of *different* wrong passwords in the last hour, and past it
  everybody at that address waits. So a service left running with an old password counts once, however
  long it goes on, and never uses up the tries of the others on its machine. An IPv6 address counts as
  the network it is in, since whoever has one has them all.
- **Counting failures there, and not different ones, was wrong in both directions.** Kept through a good
  login, they let a service with an old password, beside one that had the new one for the same user, put
  five more on the address each time the other got in, and in under half an hour the whole machine was
  waiting. Taken off again by a good login, they let a guesser beside a user who signs in every ten
  seconds have tens of thousands of guesses a day. What tells the two apart is that the service says
  the same thing every time.
- **When a wait ends, one try is let through and not everybody who was waiting.** The rest are told to
  wait until that one is settled. A burst of good logins is not affected, because nothing is held back
  until the free failures are gone.
- **It has a code of its own, and says "later" and not "no".** `AUTHENTICATION_FAILED` is for a person
  to put right, and an application may well stop at it. This one only has to be waited out. The Java
  client and a replica go on trying either way, and log the two as one thing going wrong. An older
  client reads the new code as `INTERNAL_ERROR`, with the sentence.
- **The admin port looks at what it remembers inside the attempt and not before it.** Passwords proved
  in the last thirty seconds are answered from memory. Looked at first, they would have a guesser who
  had run out told `429` for every wrong password and `200` for the right one.
- **Whoever is already in stays in**, on a connection or in the console.

The audit log has one line for each wait and none for each refusal in it, because refusing costs
nothing and a log that took a line for every one would be something to fill. The next line says how
many there were:

```
WARNING login limited remote=10.0.0.7 user=admin failures=6 wait=2s refused=41
```

### Authorization

Four permissions — `put`, `consume`, `browse`, `admin` — granted to roles over queue patterns.
`consume` is one permission rather than three because `get`, `ack`, `nack` and `release` are one
operation split across round trips; a caller who could get but not acknowledge could only hold
messages until their leases lapsed, which is a denial of service wearing a permission's clothes. What
stops that one permission from being a claim on another consumer's work is the lease check below,
not a finer permission.

Patterns are an exact name, a trailing `*`, or `*` for everything. A `*` anywhere else is **refused**
rather than matched literally: somebody who writes `ORDERS.*.EU` meant something by it, and matching
it literally would grant nothing while looking like it granted something.

There are no deny rules. A request is allowed exactly when some rule covers the caller's role, the
queue and the operation, so "who can read ORDERS?" is answered by reading the lines that mention it
rather than by simulating an evaluation order.

Two decisions worth stating:

- **Listing queues is filtered, not refused.** `queueStatistics()` with no name returns the queues the
  caller may browse. Refusing it outright would make a narrowly permitted client unusable; what it
  must never do is name a queue the caller has no business knowing exists.
- **A dead letter queue needs `put` on the target.** Otherwise a caller who may administer `ORDERS.*`
  could point `ORDERS.ANYTHING` at `PAYROLL` and have the broker deliver into it on their behalf —
  an injection path that never required permission on the target.
- **[Sending dead letters back](#sending-dead-letters-back) is held to the queues they go to.** `admin` on
  the dead letter queue and `put` on each queue a message came from; the ones for a queue the caller may not
  write to stay, and are counted. Sent to a queue the caller names instead, they are messages that caller could
  not otherwise have read, so that takes `consume` on the dead letter queue as well. Where a message came from
  is written by the broker (`RELAYMQ_SourceQueue`), and a client that sends that property has it dropped:
  otherwise whoever may write to a dead letter queue could choose where an administrator's requeue delivers.
- **`consume` on a queue is not a claim on every message in it.** A settlement is refused unless the
  session it comes from has that message leased now. The permission says which queues a caller may
  consume; it does not say which of that queue's in-flight messages are theirs. The session remembers
  which deliveries it was given, and the queue manager
  [compares the delivery](#whose-delivery-it-is) with the one that is out, so having had the message
  once is not enough. Without the check, any consumer of a queue could acknowledge,
  nack or release a message leased to a different consumer, by id: taking work away from someone
  doing it, or discarding work they were about to confirm. The refusal is `LEASE_LAPSED` and is
  identical for a message held elsewhere and a message that never existed, so nobody can probe for
  ids and learn which ones are being worked on.

### TLS

PEM certificate and key, TLS 1.3 and 1.2 only. The protocol list is set explicitly rather than
inherited from the JVM, so running the broker on an older or differently configured JVM cannot
quietly re-enable something nobody chose. A failure to set up TLS is fatal at startup: a broker that
bound without the encryption it was configured for would be serving plaintext on the port its clients
believe is encrypted.

What it says then is worked out from the files and not from the failure. Through 0.2.1 it was a stack
trace, and the last line of one told an operator who had forgotten `--tls-key-password` that a DER
value was not expected to be 48. So `TlsConfig.explain` tries the certificates and the key apart from
each other, and reads the first line of a key it cannot use. That tells a missing password from a wrong
one, and both from a cipher the JDK does not have, which openssl's old default of triple DES is. It
finds the key in the older `BEGIN RSA PRIVATE KEY` form, which is a good key that this broker does not
read: it takes PKCS #8, and `openssl pkcs8 -topk8` converts the other. And it finds a chain that does
not begin with the broker's own certificate.

A key that is sound and belongs to some other certificate is not something the libraries mind. Through
0.2.1 the broker started with one, said that it was listening, and failed every handshake. It now
compares the two before it binds: the modulus of an RSA pair, a signature made and verified for
anything else. A pair it has no way to compare is let through.

**The client verifies the hostname, and that is not Netty's default.** An `SslContext` built for a
client checks that the certificate chains to a trusted authority and, by default, nothing about
*which* server it belongs to — so any certificate from any trusted authority satisfies it.
`RelayMqClient` sets the endpoint identification algorithm by hand for that reason.
`ClientTlsConfig.insecurelySkippingHostnameVerification()` exists for certificates issued to an
address rather than a name, and says what it costs in its own name.

**A certificate is renewed by putting the new files where the old ones are.** The broker looks at the
certificate, the key and the client authorities every five seconds, and once they have changed and then
stayed the same from one look to the next, it presents the new certificate to every connection made after
that, on every port. Up to 0.3.5 a new certificate needed a restart. Its log says so:

```
TLS files read again, for connections made from now on: certificate renewed, CN=broker.internal valid until 2027-03-31T00:00:00Z
```

`reload-security` does the same without waiting, and is refused with the reason if the files will not do.
Connections that are open keep the keys they agreed on and are not disturbed, so an authority taken out
of `--tls-client-ca` stops the next connection made with one of its certificates and not one that is open.

Files that cannot be used change nothing: whatever a start would refuse is refused, and so is a
certificate that has expired or is not valid yet. The broker goes on with the one it has and logs a
warning, at once and every hour until it is put right. The certificate and its key are two files and
nobody can replace two at once, so a pair that does not match for a moment is ordinary; replace them
within a few seconds of each other and nothing is said. The contents are compared and not the dates,
because what renews certificates often does it by pointing a link at another file. (In a container, mount
the directory they are in and not the files one by one, which go on being the old ones.) The paths, and the
password of an encrypted key, are the ones the broker started with, so a new key is encrypted with the
same password or not at all.

Files that nobody replaced look like files that need no replacing. So the broker also logs a warning once
a day when the certificate in use is within two weeks of its end, or in the last fifth of its time if that
is shorter, and goes on saying so once it has expired.

The broker does not run as root, and what certbot writes can be read by root alone. A hook hands it over,
here in `/etc/letsencrypt/renewal-hooks/deploy/relaymq`:

```bash
#!/bin/sh
# Certbot runs this for every certificate it renews, the web site's too. This one is the broker's.
[ "$RENEWED_LINEAGE" = /etc/letsencrypt/live/broker.internal ] || exit 0
install -m 640 -g relaymq "$RENEWED_LINEAGE/privkey.pem"   /etc/relaymq/broker.key
install -m 640 -g relaymq "$RENEWED_LINEAGE/fullchain.pem" /etc/relaymq/broker.crt
```

Certbot passes over a hook that is not executable without a word, so make it so, and run it once by hand to
see the broker log the line above:

```bash
chmod 755 /etc/letsencrypt/renewal-hooks/deploy/relaymq
RENEWED_LINEAGE=/etc/letsencrypt/live/broker.internal /etc/letsencrypt/renewal-hooks/deploy/relaymq
```

A replica reads the authorities it trusts its leader by (`--leader-trust`) at each connection, so those can
be replaced in the same way. A client reads its files when it is made. One that trusts an authority rather
than the broker's own certificate does not notice a renewal.

The console's port is why this is more than building the thing again. The JDK's HTTPS server takes its
`SSLContext` before it starts and refuses another afterwards, so it is given one that lasts as long as the
broker and makes each connection's engine from whatever was loaded last (`ServedTls`).

Client certificates are supported (`none`, `optional`, `required`) and need `--tls-client-ca`.
Requiring them without naming an authority is refused: Netty would fall back to the JVM's public
trust store, and a certificate from *any* public authority would then be accepted as a client of this
broker — worse than not asking for one, because it looks like an extra check.

### The configurations the broker refuses to start with

Each of these is a combination that would leave a process looking healthy to its monitoring and
unusable, or insecure, in practice. All are reported as a sentence, not a stack trace.

| Configuration | Why |
|---|---|
| Binding beyond loopback with no authentication and an unrestricted policy | Anyone who can route to the port could read and write every queue. Previously a warning; a warning in a log is not a decision anybody made. |
| Requiring passwords with no TLS, without `--insecure-allow-plaintext-passwords` | Every connection would be refused at the first command, so the alternative is a broker that looks fine and serves nobody. |
| `--users` without `--policy` | Authenticates everyone and then permits none of them anything. |
| `--policy` without `--users` | Rules about roles that nothing can ever hold. |
| Client certificates without `--tls-client-ca` | See above: the public trust store would decide. |
| A `--tls-key` that is not the key of the `--tls-cert` | Every handshake would fail, on a port that accepts connections. |

### The audit log

Under its own logger name, `com.relaymq.audit`, so it can be routed somewhere with a different
retention from ordinary operational noise. It records authentications, authentication failures with
the broker's own specific reason, authorization denials, refused handshakes, and administration that
was carried out: a queue created, with its settings, purged or deleted among it. It never takes a
credential.

```
INFO    auth ok session=2a04f0cc remote=/127.0.0.1:53892 principal=warehouse roles=[producer, consumer] tls=true
WARNING auth failed session=c2739ad7 remote=/127.0.0.1:53889 reason=wrong password for user 'warehouse'
WARNING auth failed session=69d758dd remote=/127.0.0.1:53891 reason=no such user 'mallory'
WARNING denied session=2a04f0cc principal=warehouse permission=admin queue=ORDERS.EU
INFO    admin session=2a04f0cc principal=admin operation=define target=BILLS outcome=created, persistent, maxRedelivery 5, maxAbandoned 100, lease 30000 ms, dead letters to BILLS.DLQ
WARNING login limited remote=192.0.2.7 user="admin\nINFO: auth ok" failures=5 wait=1s refused=0
```

**A line is one line, and nobody the log is about can write in it.** Up to 0.3.0 nearly all of them
printed a name as it had been sent. A user name with a line break in it, from somebody who knew no password at all,
finished the broker's line and began one of their own, and that one could say that `admin` had signed
in from anywhere they liked. Now a control character, a line break of any kind, a character that
turns text round and one that Unicode says shows as nothing are written as escapes (`\n`, `\u001b`), and a value that has one, or that has a
space or a double quote in it and so could pass for the next field as well, is put in double quotes. In
such a value a backslash is doubled inside the quotes and left alone without them, so `user="a\nb"` had
a line break in it and `user=a\nb` had a backslash. `(any)` and `(none)` are the broker's own words, so a name that begins with
a parenthesis is quoted too, as an empty one is. An ordinary name looks as it always did. What follows `reason=` or `outcome=` is a
sentence and runs to the end of the line, so look for no fields after it: `reason=no such user 'x
principal=admin'` is about somebody called `x principal=admin`. A sentence is not quoted and its
backslashes are left alone, so there `\n` may have been either.

The audit log was only half of it. Unless it is routed elsewhere it shares the console with the broker's
ordinary log, which printed what a client calls itself, and queue names, and the messages of exceptions
that quote them. A line forged through any of those looks the same as one forged through the audit log.
There are too many such statements to trust each one, and the next one written would be missed, so
`bin/relaymq` puts one formatter in front of the JDK's plain text (`OneLineFormatter`): it escapes the
finished message, and the message of an exception and of everything that caused it, and leaves the
layout and the stack trace to the JDK. A handler of your own that is attached to the root logger or to
`com.relaymq` in a `java.util.logging.config.file`, and that uses `SimpleFormatter`, gets the same, with
your pattern. Any other formatter is left as it is, and so is a handler that only passes records on to
another, as `MemoryHandler` does. A program that embeds the broker does its own
logging: what the audit log hands it is already clean, and the rest is for its own formatter to escape.

## Operations

### The administration CLI

```bash
relaymq-admin \
     --host broker.internal --port 7999 --user opsadmin \
     --tls-trust ca.crt info
```

```
info                     what the broker is and what it is holding
queues                   every queue you may browse, with depths
queue NAME               one queue in detail
subscriptions            every topic subscription you may browse, with
                         its filter, its selector and how far behind it is
transactions             distributed transactions prepared here and not
                         yet resolved, with the identifier to resolve them
commit-prepared XID      commit one of them
rollback-prepared XID    roll one of them back
define NAME              create a queue
purge NAME               discard every message on a queue
requeue NAME             send the messages on a dead letter queue back to
                         where they came from; --to QUEUE for one queue
                         instead, --max N for only that many
delete NAME              remove a queue and its messages
prune                    discard log records recovery no longer reads
reload-security          re-read the user and policy files and the
                         certificate, and disconnect
                         users whose line has changed
replication              this broker's role, who it thinks leads, and
                         how its replicas keep up
promote                  make this broker the leader of a new epoch
add-broker ID HOST PORT  add a broker to the cluster, once it has caught
                         up; HOST and PORT are where the other brokers
                         will reach it
remove-broker ID         stop the cluster counting a broker, this one
                         included
put QUEUE BODY           send a message, for a smoke test
get QUEUE                look at the next message
```

The two membership commands are the only ones whose exit status depends on what the broker *said*
rather than on whether it answered. "Not the leader", "already a member", "a change is already
running" are complete and correct answers that a script must still see as failures, and the broker
sends them as results rather than as errors precisely so the current membership comes back with them
— an operator who asked needs to see where the cluster is either way. So those two print the
membership whether or not the change happened, and exit non-zero when it did not.

Aligned tables by default; `--json` prints one object per command for scripts, so nobody has to
parse a table with `awk` and have it break the next time a column is added. Exit status is `0` for
success, `1` for a broker that refused or could not be reached, and `2` for a command line that
could not be understood — a health check can therefore tell "the broker said no" from "you typed it
wrong".

There is deliberately **no `--password` flag**. A password on a command line is visible in the
process table to every other user on the machine and is written verbatim into the shell's history,
where it stays. `--user` prompts for it; `--password-stdin` reads it from a pipe, which is the form
that composes with a secret store.

`get` returns the message to the queue unless you pass `--ack`. Looking at a queue should not hide a
message from its real consumer for a visibility timeout.

`info` reports the **body cache** — how much of its budget is in use, and the hit rate — because
since milestone 16 a delivery whose body is not cached is a disk read, and a broker that has started
paying for one on every delivery would otherwise look identical to one that is not. The rate is
expected to be low while a deep backlog drains, since the cache holds the newest bodies and a queue
drains oldest first; it is worth a look on a queue that is *not* deep. See [The log is the message
store](#the-log-is-the-message-store).

### Broker-wide permissions

Pruning the log and reloading the user file belong to no queue, but the policy language is written
in queue names. They are granted against the reserved target `$broker`:

```
broker-admin:$broker:admin,browse
queue-admin:*:admin,browse,put
replica:$broker:replicate
```

A wildcard **never** matches a name beginning with `$`. An operator who writes `admin:*` means
"every queue"; reading it as "and also permission to prune the log and re-read the user file" would
grant more than was asked for, which is the one direction a permission system must not err in. For
the same reason a queue may not be named with a leading `$`.

Note that a role which creates queues needs `put` on the dead letter queues it names, as the second
rule above has. That is the milestone 5 guard: without it, a caller allowed to administer `A.*`
could point `A.ORDERS` at `PAYROLL` and have the broker write there on their behalf.

Purging needs `admin`, not `consume`. A consumer is trusted to take messages and deal with them;
throwing the queue away is a different act, and an application granted consume rights to do its job
should not be one bug away from emptying the queue.

| Operation | Needs |
|---|---|
| `prune`, `reload-security`, `promote` | `admin` on `$broker` |
| `transactions`, `commit-prepared`, `rollback-prepared` | `admin` on `$broker`, unless this very connection prepared the branch; see [Who may do which half](#who-may-do-which-half) |
| `info`, `replication` | `browse` on `$broker` — an operator deciding whether to promote has to read the positions first, and a monitoring account that can read and change nothing is the right account to be scraping them |
| `FetchRecords`, `RequestVote` | `replicate` on `$broker`, which `admin` does **not** imply |

### Log pruning

The log records every acknowledgement as faithfully as every put, so a broker that is never pruned
grows for as long as it runs. Pruning is what bounds it.

A record can go only if replaying without it would rebuild exactly the same queues. That is true of
every record below the **horizon**: the earliest log position any live message or open transaction
still depends on. The queue manager tracks, for each live message, where its `Put` record sits, and
for each open transaction, where its first record sits; the horizon is the lowest of those.

Three properties make it safe to lose power in the middle of a prune:

- **Whole segments only.** A segment is the unit a log can drop without rewriting anything.
- **Oldest first, one at a time.** An interrupted prune leaves a prefix of the log with no holes in
  it. Deleting out of order could leave a gap, and recovery would replay what came after the gap as
  though nothing were missing — silently resurrecting acknowledged messages.
- **The header re-stated first.** Queue settings are logged once, at creation, so they sit at the
  very front of the log — exactly the region pruning wants to drop. Each prune writes every
  persistent queue's definition again, above the horizon, and forces it, *before* deleting anything.
  Replaying a define over an existing queue therefore updates its settings rather than being
  ignored, because after a prune a define routinely arrives after the puts it governs. The epoch and
  the cluster's membership are re-stated for the same reason, so what survives a prune is a log that
  still describes the whole world: who leads, who is in the cluster, and what the queues are. So is how
  far transaction and message ids have got. Until 0.3.2 it was not, and a broker that was pruned with its
  queues empty and then restarted numbered from 1 again. A consumer that recognises a message it is sent
  twice by `Message.id()`, as this file tells it to, could take a new message for an old one. The epoch
  re-stated is the one the last record was written in, which is not always the one the broker is in: it
  may have voted in a later one before it was started by itself. Said here, that one would read as a
  leadership beginning, and [what was open across the prune would go](#a-follower-decides-nothing).

Until a define arrives, the queue it is about is made up from what a queue has by default. **One queue
cannot have the defaults**: the dead letter queue the broker makes for itself, whose own dead letter queue
would then be itself. Up to 0.3.4 that was tried all the same, and refused in the middle of recovery. A
broker that had pruned its log and was stopped with a message waiting on `RelayMQ.DEAD.LETTER.QUEUE` did
not start again, and said `queue RelayMQ.DEAD.LETTER.QUEUE cannot be its own dead letter queue`. Nothing was
lost by it: the log is whole, and a release that has this put right starts on it as it stands.

The cost is a handful of small records per prune. The alternative is a broker that forgets its dead
letter targets the first time it tidies up.

One consequence is visible in `RecoveryReport`: an acknowledgement can outlive the put it cancels,
when the two landed in different segments and only the older one fell below the horizon. Those show
up as dangling acks on the next recovery. They are expected after a prune, not a fault.

The broker prunes hourly by default (`--prune-period`), because a broker nobody is watching must
still bound its own disk. `prune` is for when the disk, rather than the timer, has become the
pressing concern.

A **follower does not prune**. Pruning re-states queue definitions by appending records, and a
follower's log has to stay byte-identical to its leader's, so a follower that pruned would write
records of its own and diverge from the broker it is copying. Its automatic prune is therefore
skipped and its disk use is bounded only by its leader's. Storing queue definitions in a manifest
beside the log, rather than only in the log, is what would fix this.

Nor can the leader ship records it has pruned away. A replica asking for a sequence below the
leader's oldest is sent back to the start of the leader's log instead — see
[Reseeding a replica](#reseeding-a-replica). Folding the replicas' positions into the prune horizon,
so a leader never prunes past what a replica has yet to receive, is not done: a replica that is down
would then stop the leader bounding its own disk, which is the failure pruning exists to prevent.

### Purge and delete

Both are one log record, whatever the depth. An acknowledgement per message would make purging a
deep queue cost as much as filling it did, and would be the slowest operation in the broker
precisely when someone is reaching for it to recover from a flood. Replay is ordered, so neither
needs a watermark: what was put before the record is cleared, and what was put after it is not.

A purge takes the in-flight messages too. A purged queue that still delivers would be a strange
thing, and the consumer holding one gets the same answer it already gets for a lapsed lease.

`delete` is **refused while a transaction that has used the queue is unresolved**, because it may be
holding messages on the queue about to vanish. Waiting for it to finish is a far better answer than
inventing a rule for what a commit against a deleted queue should mean. The refusal says so, and says to
try again. Up to 0.3.2 any transaction would do, on any queue, so one client that kept one open stopped
every delete in the broker, and the refusal counted other people's transactions out loud.

### Sending dead letters back

A message is on the dead letter queue because something could not handle it. Usually that something is then
put right, and the messages have to be tried again:

```bash
relaymq-admin requeue RelayMQ.DEAD.LETTER.QUEUE              # each to the queue it came from
relaymq-admin requeue RelayMQ.DEAD.LETTER.QUEUE --max 1      # one, to see whether it works now
relaymq-admin requeue ORDERS.DLQ --to ORDERS.REPAIR          # all of them to a queue that is named
```

The console has a button for the first, and `RelayMqClient.requeue` and
`POST /api/v1/queues/{name}/requeue` do all three. Before this the way to do it was a program that took each
message and put a copy back, which needs a transaction to be safe and changes the message's id.

**A requeued message is the same message, starting again.** It keeps its id, body, properties and priority,
and goes in where its age puts it, which is usually the front. Both of its
[counts](#what-a-returned-delivery-counts) are gone, along with what the broker noted on it when it
gave up. If what made it fail has not been put right, it is back on the dead letter queue after as many
attempts as the first time.

**Each move is one transaction in the log**, as the one that brought it was: its removal and its arrival are
both there after a crash or neither is, so it is never on both queues or on none. What is in flight is with a
consumer, and is left alone.

**What cannot go stays where it is**, and the answer says how many stayed and why: the queue it came from has
been deleted, or is full, or is one the caller may not write to; the broker did not dead-letter it, so there is
nothing to say where it came from; it is with a consumer; its body cannot be read, which the log explains. The
[limits](#limits) apply here, as they do to nothing else the broker already holds. They are left out
elsewhere because refusing would lose the message, and here it would only leave it where it was. A
subscription's queue is never a place to send one, since what is on it is what was published to its topic.

**A long queue is done in parts**, of 256 messages or 4 MiB, each forced to disk by itself. The broker does
nothing else while it writes a part, and between parts everybody else gets a turn. Each answer says where it
stopped, and the tool, the client and the console ask on from there until they come to the end; over HTTP that
is `next` in the answer, to be sent as `after`.

In the first version each began at the front. But that is where a message comes back to that has failed again,
being as old as it ever was. With a consumer that is still broken, a queue of 600 would have its first 256 sent round
two or three times and its last 344 not at all, and the tool would report 600 moved. A review found it.

The bodies are read before the broker's lock is taken. They were read under it at first, 256 of them one at a
time, and a trial on a busy Windows machine, where opening a file is slow, had every other client waiting most
of a second for each part.

**It does not wait for replicas**, in the way a purge does not. If the leader is lost straight afterwards, the
one that takes over may never have heard of it; the messages are then still on the dead letter queue, and the
answer to that is to ask again.

### Limits

A broker with no limits has them anyway: the disk, the heap and the operating system's supply of
file descriptors. The difference is who finds out and how. Reaching one of those takes the whole
broker with it, every queue and every client, and the client that caused it is told the same thing
as all the others, which is nothing. A configured limit is reached by the client responsible, who
gets a refusal that says so.

```bash
relaymq --data ./relaymq-data --max-queue-depth 100000 --max-connections 500 --min-free-disk 2048
```

| Flag | Default | Refuses | With |
|---|---|---|---|
| `--min-free-disk MB` | 512 | a put or publication that would write a body while less than this is free | `STORAGE_LOW` |
| `--max-queue-depth N` | off | a put to a queue already holding this many | `QUEUE_FULL` |
| `--max-connections N` | off | a client connecting when this many already are | `TOO_MANY_CONNECTIONS` |

`off` is spelled out and `0` is refused, for the reason `--prune-period` does the same: zero is what
somebody types for "none allowed" and for "no limit", and a broker that accepts no connections
because of it looks exactly like a broker that is down. The line a broker prints at start-up states
all three, including the ones that are off, and the limit on [failed logins](#guessing-a-password),
which is of another kind: it is not about room, and it is on unless switched off.

#### A refusal is an answer, on every protocol

Each limit has an error code of its own, because the right response to all three is the same and
is not the response to anything else: send the same request again later. A producer told
`INVALID_ARGUMENT` would be right to give up; one told `STORAGE_FAILURE` would be right to worry
about its last message. Neither is true here. Nothing was wrong with the request and nothing took
effect.

| Client | A full queue or a low disk | Too many connections |
|---|---|---|
| Native | `BrokerException`, `isResourceLimit()` | the same, from `connect` |
| JMS provider | `jakarta.jms.ResourceAllocationException` | the same |
| AMQP 1.0 | the delivery is `rejected` with `amqp:resource-limit-exceeded` | the connection is closed with it, after `open` |

The connection a put was refused on stays up, and over AMQP so does the link, with its credit: the
sender did nothing wrong. A broker that dropped a producer for meeting a limit would turn
back-pressure into a reconnection storm. A client refused at the handshake *is* hung up on, since a
socket left open would be the very thing the limit exists to bound.

The three codes were added without a new protocol version. No payload changed shape, and an older
client reads a code it does not know as `INTERNAL_ERROR`, which is a refusal and is what it would
have been told before.

#### Queue depth

What is counted is everything the queue is answerable for, not what happens to be ready: messages
ready, messages delivered and not yet settled, messages a prepared transaction is holding, and
messages whose records are still being forced. The last matters more than it looks. Under group
commit every producer waiting on the same flush has a message in exactly that state, on none of the
queue's collections, and a limit that looked only at those would admit all of them at once.

A transaction's own uncommitted puts count against it, so one transaction cannot walk a queue past
the limit a message at a time, and the refusal comes at the put, where a producer can still do
something about it. **A commit is never refused.** A commit that fails for want of room is a unit of
work the application has no way to make smaller.

[Sending dead letters back](#sending-dead-letters-back) does stop at a full queue, since the message is
still on the queue it was to leave. Nothing the broker does on its own behalf is refused, though: a redelivery, a dead-lettering, a
rollback returning a message, replay, and a record arriving by replication all pass. Each is a
message the broker already accepted, and the alternative to keeping it is losing it. For the same
reason a queue already deeper than a newly set limit keeps everything it has and takes nothing more
until it has drained.

A **publication is not refused for depth**. It is one record for every subscription it matches, and
refusing it because one of them is full would let the slowest reader of a topic decide what the
others receive. A subscription nobody drains is therefore bounded by the disk floor and by nothing
else; see [Known limits](#known-limits).

The limit is one number for every queue, and it is not in the log. It is how this broker is being
run rather than something a queue was defined with, so it changes by restarting with another number,
and a replica may be run with a different one.

#### Free disk

On by default, unlike the other two, because it protects the one thing the broker cannot recover
from by itself. A log that cannot be appended to cannot record an acknowledgement, and an
acknowledgement is what lets the log be pruned: a broker that fills its disk completely has no way
left to empty it.

So the floor refuses only what adds a body — a put, or a publication with at least one durable
subscription to receive it — and goes on accepting everything that finishes work already held.
Acknowledgements, commits, rollbacks and the pruning that follows them are small records, and the
space kept back is what they are written into. A non-persistent queue is not concerned: it writes
nothing, so refusing it would protect nothing.

Asking the file system how much is free is a system call, and a put is too hot a path for one each.
The broker asks once a second and, in between, subtracts what it has accepted since from what it was
last told. That errs towards refusing a little early, never late. If the store cannot be read at all
the floor fails open with one warning in the log: a broker that stopped taking messages because a
monitoring call failed would be an outage caused by its own safety check.

The floor is a size, not a fraction, and is measured on the volume holding the data directory.
Anything else that writes to that volume spends the same reserve.

#### Connections

Counted when a client says who it is — a native session that has answered `Connect`, an AMQP
connection that has sent `open` — and counted once across both listeners, because what the limit
protects is the process and it does not care which port a socket came in on. The administration API
is another port, holds no connection open, and is not counted, so the console still works on a
broker that is turning clients away.

**An administrator and a replica are let in past it**: any caller with `ADMIN` or `REPLICATE` on
[`$broker`](#broker-wide-permissions). A limit that can lock out the person who would raise it, or
the replica that makes the broker's writes safe, is one nobody dares set low enough to be useful.
They are still counted, so `relaymq_connections` is how many connections there are; they are simply
never the one refused. Rights over some queues are not enough — an application team is routinely
given `ADMIN` on queues of its own, and that must not be a way round the limit.

The check comes after authentication, which decides two things. A caller with a wrong password is
told the password is wrong and never learns how busy the broker is; and nobody holds a place without
credentials.

Without `--policy` every caller is allowed everything, so every caller would qualify as an
administrator and the limit would admit all of them. There it applies to everybody alike —
**replicas included**, so a cluster run without a policy should not be given a connection limit its
replicas could meet.

#### What an operator sees

| Family | Type | What it answers |
|--------|------|-----------------|
| `relaymq_puts_refused_total{reason}` | counter | messages refused, `queue_full` or `disk_low` |
| `relaymq_connections_refused_total` | counter | clients turned away at the handshake |
| `relaymq_connections` | gauge | clients connected now, both listeners together |
| `relaymq_max_connections`, `relaymq_max_queue_depth`, `relaymq_min_free_disk_bytes` | gauge | the limits in force; `0` where there is none |

The counters are the point. A limit never reached is a line in a start-up banner; one being reached
is a producer being told no, and `rate(relaymq_puts_refused_total[5m])` is how its operator finds
out before its owner does. The limits go out beside them so that an alert can be written as a
fraction — `relaymq_queue_depth / relaymq_max_queue_depth` — rather than against a number copied from
a command line.

There is no gauge for free disk, deliberately. The broker looks when a message arrives and not
otherwise, so on a quiet broker the figure would be as old as the last put, and a stale gauge that
looks live is worse than none. The machine's own exporter is the place to read it. Each refused
connection is also written to the [audit log](#the-audit-log).

### Metrics

```bash
relaymq --data ./relaymq-data --metrics-port on
curl -s localhost:9099/metrics
```

Prometheus text exposition on `/metrics`, plus `/healthz` for a liveness probe. Off unless
`--metrics-port` asks for it; `on` means the conventional 9099, a number means that port, `0` means
any free one, and `off` means off.

Most of what a dashboard wants already existed inside the broker — queue depths, replica positions,
the force count, the epoch — reachable only through the administration CLI, one question at a time,
by a human being. This is the same numbers, in the format a scraper reads, so a graph can be drawn
without anybody being awake. The one thing it had to measure rather than expose is how long an
`fsync` takes.

#### Counters, not rates

Nothing here reports a rate, although a rate is what you want. That is the format's design, and it
is the usual thing to get wrong. A counter goes out as a monotonically increasing total and the
scraper divides by elapsed time:

```promql
rate(relaymq_queue_enqueued_total[5m])
```

An exporter that computed "messages per second" itself would be averaging over an interval of its
own choosing, and no query could then widen it, narrow it, or line it up against anything else. So
`relaymq_queue_enqueued_total` is a total, and the arithmetic is somebody else's.

Counters restart at zero when the broker does, which the format expects — a scraper sees the value go
backwards and reports no rate for that interval rather than a negative one. Nothing is persisted to
make a counter survive a restart, because a counter that survived one would hide it.

#### What is exposed

| Family | Type | What it answers |
|--------|------|-----------------|
| `relaymq_build_info{version}` | gauge | which build is running; always `1`, the answer is the label |
| `relaymq_uptime_seconds` | gauge | how long this broker has been accepting connections |
| `relaymq_parked_gets` | gauge | consumers waiting on an empty queue |
| `relaymq_queue_depth{queue}` | gauge | messages available to deliver |
| `relaymq_queue_in_flight{queue}` | gauge | delivered and not yet settled |
| `relaymq_queue_held{queue}` | gauge | held for a consumer that asked to wait |
| `relaymq_queue_in_doubt{queue}` | gauge | promised away by a prepared transaction; also part of `in_flight`, and nobody is going to acknowledge one |
| `relaymq_queue_enqueued_total{queue}` | counter | arrivals, for `rate()` |
| `relaymq_queue_acknowledged_total{queue}` | counter | acknowledgements, for `rate()` |
| `relaymq_subscriptions` | gauge | topic subscriptions that exist right now, durable and not |
| `relaymq_publications_total` | counter | publications accepted, for `rate()` |
| `relaymq_publication_copies_total` | counter | copies those publications produced; divided by the line above it is the average fan-out, and a figure that climbs is a subscription set growing |
| `relaymq_publications_discarded_total` | counter | publications no subscription matched, and which therefore wrote nothing; a rate near the publication rate means somebody is publishing into a topic nobody reads |
| `relaymq_selector_scanned_messages_total` | counter | ready messages a selector was evaluated against; far above the delivery count means consumers want what the queues have not got |
| `relaymq_puts_refused_total{reason}` | counter | messages refused because a [limit](#limits) was reached, `queue_full` or `disk_low`; a rate here is a producer being told no |
| `relaymq_connections`, `relaymq_connections_refused_total` | gauge, counter | clients connected on both listeners, and clients turned away at the limit |
| `relaymq_max_queue_depth`, `relaymq_max_connections`, `relaymq_min_free_disk_bytes` | gauge | the limits in force, `0` where there is none |
| `relaymq_log_segments`, `relaymq_log_bytes` | gauge | what pruning is bounding |
| `relaymq_log_next_sequence`, `relaymq_log_oldest_sequence` | gauge | the ends of the log; the oldest is above zero once pruned |
| `relaymq_log_live_messages` | gauge | put records recovery would still have to read |
| `relaymq_log_open_transactions` | gauge | begun and neither committed nor rolled back |
| `relaymq_prepared_transactions` | gauge | branches prepared and not yet resolved |
| `relaymq_log_force_seconds` | histogram | how long the disk takes to promise |
| `relaymq_replication_role{role}` | gauge | `1` on the role held, `0` on the other |
| `relaymq_replication_epoch` | gauge | the leadership in force |
| `relaymq_replication_accepting_writes` | gauge | whether a write can be acknowledged right now |
| `relaymq_replication_elections_total` | counter | leaderships stood for; a *rate* here is a flapping cluster |
| `relaymq_replication_reseeds_total` | counter | times this broker discarded its log and started again |
| `relaymq_replica_lag_records{replica}` | gauge | how far behind each replica is |
| `relaymq_replica_last_contact_seconds{replica}` | gauge | how long since it last fetched |
| `relaymq_replica_caught_up{replica}` | gauge | whether it holds everything this broker does |

The four worth an alert: `relaymq_replication_accepting_writes` at zero means the broker is refusing
writes, `rate(relaymq_replication_elections_total[15m])` above zero for any length of time means the
cluster cannot keep a leader, a `relaymq_replica_lag_records` that climbs without falling means a
replica that will eventually need [reseeding](#reseeding-a-replica), and
`relaymq_prepared_transactions` above zero for long means a distributed transaction nobody finished,
holding messages no consumer will ever be offered.

#### The fsync histogram

An `fsync` is the only thing in this broker that costs milliseconds, and every durable write waits
for one, so it is the number that explains a slow broker when nothing else does.

It is a histogram rather than an average, because an average fsync time is close to useless: the
figure that wakes somebody is the tail. A disk that answers in 200 microseconds nine hundred times
and in two seconds once has an excellent average and a serious problem.

```promql
histogram_quantile(0.99, rate(relaymq_log_force_seconds_bucket[5m]))
```

Buckets straddle the three disks this is likely to meet — tens of microseconds for NVMe, hundreds for
a consumer SSD, milliseconds to tens of milliseconds for a spinning or network volume — and the
buckets above that exist to make a stall visible rather than to measure it, since past a second the
useful question stops being *how slow* and becomes *how many*.

Only forces on the durability path are counted: the ones a writer waits for, and the background
flusher under `--sync interval`. Rolling a segment, truncating and closing also force, and are
deliberately left out, because they are nobody's latency and counting them would spoil the one ratio
the force count exists for — records appended per force, which is the group-commit batch size.

Adding the histogram turned up a reporting bug that predated it. Under `--sync interval` the
background flusher is the only thing that forces, and it was forcing without counting: `forceCount`
read zero for the life of such a broker, so records-per-force was a division by zero and a dashboard
would have shown a disk being asked for nothing. Both paths now go through one method, which is why
the count and the latency cannot disagree about what was measured.

#### This endpoint has no authentication

Because every scraper expects none, and an exporter that demanded credentials would simply not be
scraped. That is the convention being followed, not a judgement that the data is harmless — it is
not. Queue names, depths, and the identity and lag of every replica are visible to anyone who can
reach the port, which is enough to map a deployment and to see when it is struggling.

So: the listener is off until asked for, it binds the same address the broker does — loopback unless
that was deliberately changed — and putting it on a public interface is a decision an operator makes,
not a default they inherit. It serves no command, reads no request body and has no route that writes
anything; the worst a request can do is read numbers.

It also runs on threads of its own rather than on the broker's event loops, two scrapes at a time. A
scrape must not be able to interfere with a put, and the whole argument for exposing metrics is that
watching a broker should not change it.

### The administration API

```bash
relaymq --data ./relaymq-data --admin-port on
curl -u alice:alice-password https://localhost:9900/api/v1/queues
```

Everything the administration CLI can do, as JSON over HTTP, on a port of its own. Off unless
`--admin-port` asks for it; `on` means 9900, a number means that port, `0` means any free one, and
`off` means off.

| Route | Method | What it is |
|---|---|---|
| `/api/v1/` | `GET` | what this API offers, and whether it offers writes |
| `/api/v1/queues` | `GET` | every queue, with depth, in flight, held, in doubt and lifetime totals |
| `/api/v1/queues/{name}` | `GET` | one queue, as the same object the listing holds |
| `/api/v1/queues/{name}` | `DELETE` | delete the queue and everything on it |
| `/api/v1/queues/{name}` | `PUT` | create the queue, with its settings in the query string |
| `/api/v1/queues/{name}/purge` | `POST` | delete every message, keep the queue |
| `/api/v1/queues/{name}/requeue` | `POST` | [send dead letters back](#sending-dead-letters-back), a part of them at a time: again, with `?after=` and what the answer has as `next`, until that is empty. `?to=QUEUE` for one queue instead, `?max=N` for that many |
| `/api/v1/subscriptions` | `GET` | every topic subscription, with its filter and selector |
| `/api/v1/subscriptions/{name}` | `DELETE` | unsubscribe |
| `/api/v1/broker` | `GET` | version, uptime, log size, body cache, totals |
| `/api/v1/replication` | `GET` | role, epoch, quorum, every replica's position |
| `/api/v1/replication/promote` | `POST` | promote this broker to leader |
| `/api/v1/transactions` | `GET` | every branch prepared here and not resolved |
| `/api/v1/transactions/{xid}/commit` | `POST` | commit one of them |
| `/api/v1/transactions/{xid}/rollback` | `POST` | roll one of them back |
| `/api/v1/log/prune` | `POST` | discard log segments nothing still needs |
| `/api/v1/security/reload` | `POST` | re-read the user file, the policy and the certificate, and disconnect users whose line has changed |
| `/api/v1/session` | `GET`, `POST`, `DELETE` | the console's own: who is signed in, sign in, sign out |

`PUT /api/v1/queues/{name}` creates a queue and answers `201`. Its settings are in the query string,
where every other argument this API takes is in the address and no route but the sign-in reads a
body:

| Setting | Default | |
|---|---|---|
| `persistent` | `true` | `false` keeps its messages in memory only |
| `maxRedelivery` | `5` | failures a consumer may report before a message is dead-lettered |
| `maxAbandoned` | `100` | deliveries that may end with nothing said before it is |
| `deadLetterQueue` | the name and `.DLQ`, or none for a queue in memory | to have none is `noDeadLetterQueue=true`; a blank name is refused, being what a script sends whose variable is not set |
| `visibilityTimeoutSeconds` | `30` | how long a consumer may hold a message |

These are the CLI's defaults. A setting that is unknown, repeated or not understood is `400` and
named, since a queue keeps the settings it was created with, and one created without a setting
somebody misspelled has to be deleted to be put right. A `+` in a value is refused too: half of what
writes a query string means a space by it and the rest means a plus sign, so write `%20` or `%2B`.

**A name in a path is decoded once.** It used to be decoded twice, by the JDK's `URI` and then by
`URLDecoder`, which is for HTML forms and reads `+` as a space. The console encoded `A+B` correctly
and its Purge button emptied `A B`. The path is now split as it was sent and each segment is
percent-decoded once. Bytes that are not UTF-8 are `400`: a lenient decoder makes the same
replacement character of all of them, so two names would have become one.

A refusal comes back as the status that means what the refusal means: `403` for a permission the
principal does not hold, `404` for a queue that does not exist, `409` for a command that reached a
broker which is not the leader, or for a queue that is already there (`error` in the body says
which), `503` for a write that its replicas do not have, `400` for a request that was not
understood, `500` for a change the disk did not take. That last one was `400` until it was noticed
that it told whoever asked for a purge that they had asked wrongly. It is not `503`, which invites
the same request again shortly: a log that has failed a write takes nothing more until the broker is
restarted.

An API that answered `200` with the failure in the body would make every client write its own error
handling and make every proxy, log and dashboard look as though nothing had gone wrong — and a purge
that was refused would look exactly like one that happened.

#### There is one gate, and HTTP queues behind it

No route touches the queue manager. Each one builds the same `Command` the wire protocol builds,
marks a session with the principal the request authenticated as, and hands both to the same
`CommandHandler` every other client goes through.

That is more code than calling the manager directly, and the reason is that an administrative
command carries four things besides its own work: a permission check against the policy, a
leadership check so a follower does not purge a queue it does not own, an audit entry, and a
refusal written in words a person can act on. A second path to the same operations would have to
repeat all four. The repetition is not hypothetical — this broker has already had the bug where
commands that bypassed the dispatcher were not refused the way the ones going through it were, and
`SecurityIntegrationTest` exists because of it. An HTTP route reaching past the handler would be
that bug again, with a browser in front of it.

So a purge from the console and a purge from the CLI are the same purge, refused by the same policy,
and the audit log records both the same way.

#### Reads and writes are split by method, so a deployment can withhold half

`--admin-read-only` serves the reading half and refuses everything else with `403` — before
authenticating, because the answer does not depend on who is asking: the operator withheld writes
from everybody. Signing in to the console and out of it are the exception, since a console that may
only be looked at is still one somebody has to sign in to.

`GET` and `HEAD` read; everything else writes. That is a rule of one line, and it cannot fall out of
step with the routing table the way a hand-maintained list of read-only paths would — the first time
a route was added by somebody who did not know the list existed. The failure mode of forgetting
matters here: a route left off a deny-list is a write that a read-only deployment performs.

The API's index reports which half is on offer, because there is no harmless write to probe with.
Finding out whether purging is permitted by purging something is not a question anybody asks twice.

#### Signing in

**HTTP Basic**, checked against the same user file and the same policy as every other client. A name
and password that work on the wire work in a browser, the roles behind them are the same roles, and
an action taken from the console appears in the audit log beside one taken from the CLI.

For a script that is all there is: the password goes with every request, and there is nothing to
issue, expire or revoke. A person at the console signs in once instead; see
[Signing in to the console](#signing-in-to-the-console).

| Answer | When |
|---|---|
| `401` with `WWW-Authenticate: Basic` | no credentials, or they were not accepted; the console is told the same without the header |
| `400` | the `Authorization` header could not be read at all |
| `403` | a password was offered to an **unencrypted** admin endpoint, or the principal is not allowed the operation |
| `429` with `Retry-After` | [too many wrong passwords](#guessing-a-password) came before this one, which was not looked at |

A wrong password and an unknown user are refused in exactly the same words, so a browser cannot be
used to find out which names exist. Which it was goes to the audit log, where an operator needs it.

#### A password still may not cross a network in the clear

The broker refuses a password offered on an unencrypted connection unless the operator has set
`allowPasswordsOverPlaintext`, and the admin endpoint applies that rule too — *before* the password
is checked, because verifying a password somebody has already read off the wire confirms to them
that it is the right one.

The endpoint decides this for itself rather than asking whether the broker has TLS. A broker can
serve TLS to its clients and a plain HTTP admin port at the same time, and that combination is the
one the rule exists for. Basic also re-sends the password on *every* request, where the wire
protocol sends it once per connection, so an admin endpoint that waived the rule would be the
largest plaintext-password exposure in the product and would be reached by opening a browser.

`--admin-transport` says what the port really is: `TLS` (the default when the broker has a
certificate), `PLAINTEXT`, or `TLS_TERMINATED_BY_A_PROXY` for a port that is plain HTTP because
something in front of it already encrypted the path. The third exists because the broker cannot tell
the difference and will not guess in either direction. A broker configured for `TLS` with no
certificate refuses to start, rather than starting and serving plaintext on a port whose users
believe it is encrypted.

#### A write may not be set going by another site

Basic credentials are cached by the browser and attached to every later request to the same origin,
including one that a page on an unrelated site caused. So an operator who has opened an API address in
a browser today, and answered the dialog, can be made to purge a queue by visiting a page containing
nothing but a form pointed at this port: their browser supplies the credential, and the broker sees an authenticated, authorised
request from an administrator — because that is precisely what it is. Nothing in the authentication
can tell the difference. The credential is genuine and the person really does hold the permission.

So a write is refused when the browser says the request was set going elsewhere. The test is
`Sec-Fetch-Site`, which is set by the browser and cannot be set by the document making the request —
unlike `Origin` or `Referer`, it is a statement by the browser about the page rather than by the page
about itself, and it needs no knowledge of what address the broker is reached at, which is the other
reason to prefer it behind a proxy. `same-origin` and `none` (typed, or a bookmark) go through;
`cross-site` and `same-site` do not. A sibling subdomain counts as another site: a broker on an
internal network shares its domain with everything else on that network, so "somewhere else in the
company" is not a weaker attacker position than "somewhere else entirely" and is often a stronger
one.

A request that does not carry the header at all is not treated as suspicious, because every
non-browser client is in that position — `curl`, a script, the CLI, a monitoring job — and refusing
them would make the API usable only from a browser, which is the opposite of what it is for. Reads
are not checked either: a browser will not hand the answer to the page that asked for it without CORS
headers this broker does not send.

The console has a second defence that does not rest on the browser saying so, which matters because a
browser sends `Sec-Fetch-Site` only to an address it considers secure: its cookie counts only beside
a header no other site can add.

Like the read-only split, this is decided before authenticating. The answer does not depend on who is
asking, so finding it out should not cost a key derivation.

#### Verified passwords are remembered for thirty seconds

Checking a password costs one PBKDF2 derivation at 210,000 iterations — about 95 ms on the machine
this was written on, which is what the iteration count is for. A connection pays that once. A Basic
client pays it on every request, so a successful verification is remembered for 30 seconds, keyed by
an HMAC of the credential under a key made fresh at startup. An HMAC rather than a digest because a
heap full of digests of real credentials is a wordlist attack waiting for a core dump.

**A revocation does not wait for that.** What is remembered includes the user file's generation,
which a reload increments, so every remembered verification stops counting the moment an account is
taken away — whichever path ran the reload, because the counter lives in the user store rather than
in the HTTP layer. Refusals are never remembered: a wrong password costs a derivation every time, and
counts towards [the limit](#guessing-a-password).

#### Callers who never finish

The JDK's server hands a connection to its executor when the first byte of a request arrives, and
reads the rest on that thread, for as long as it takes. On a pool of four, four connections that
each sent half a request, promised a body, or began TLS and stopped were the end of the admin port.
The metrics port had two threads, and two such connections made `/healthz` look dead. None of them
needed a password.

`HttpWorkers` runs both ports and has two limits where there was one. As many requests are
*answered* at once as before, four and two, because that is what costs the broker something. Eight
times as many may be *on the wire*, arriving or being sent back. When those are all taken as well,
whoever has kept the broker waiting longest is cut off, once they have had a quarter of a second. So
nobody is cut off for being slow while there is room, and a client that is slowly reading an answer
is counted from the last piece it took.

Cutting off is an interrupt, which closes the socket the thread is waiting on. It is the one place
in this broker that interrupts a thread, and it never does so between a request having arrived and
its answer being ready, because in between there may be a file under it. The JDK's own
`sun.net.httpserver.maxReqTime` was not used. It is one number for a whole JVM, read when the first
server is created, so an application that embeds the broker might never have it, or might have it
unasked.

### The console

```bash
relaymq --data ./relaymq-data --admin-port on
# then open https://localhost:9900/
```

An overview with the broker's totals, two charts and the deepest queues; then a page each for the
queues, the subscriptions and — when there is one — the cluster or a distributed transaction left in
doubt, refreshing every five seconds, with a button to create, purge or delete a queue, send
[dead letters back](#sending-dead-letters-back), unsubscribe, prune the log, reload security, promote
a follower, and commit or roll back a prepared transaction. The bar
across the top stays in view and says which release this is, whether it uses TLS and asks for a
password, and whether the numbers below are still being updated. It follows the browser's light or
dark setting.

The form for a new queue does not take a blank name, `.` or `..`. The name is part of the address
the queue is created at, and a browser takes the dots out of an address however they are encoded, so
the refusal that came back was about a different route. The CLI can create a queue called `.` or
`..`, and the console cannot purge or delete one.

Two of those pages are not offered until they have something in them, and for the same reason: a
broker that is not replicating and a broker with nothing in doubt are both the normal state, and a
permanently empty page is one an operator learns to stop looking at. See
[Distributed transactions](#distributed-transactions).

The charts are drawn from what the page has seen since it was opened, fifteen minutes of it at most.
The broker keeps no history, and a graph of last week is what the [metrics](#metrics) are for. The
rates are the movement of each queue's lifetime totals between two refreshes. Those totals count a
purge as acknowledging, so one made from this page is left out of the chart, and one made anywhere
else is drawn as a spike.

It ships inside the broker's jar: three files, no framework, no npm, no build step, and `mvn
package` stays self-contained. Every kilobyte of it is a kilobyte in every deployment, served by a
process whose job is something else, so a dependency would also have to be vendored, audited and
upgraded on the broker's release schedule. That is a poor trade for a handful of tables.

#### It is a client of its own API, with no privileges of any kind

The console calls the routes above over the same authenticated connection a script would. Everything
it can do, `curl` can do; everything it is refused, `curl` is refused too. A read-only deployment
serves it without any of the buttons, and a principal holding `browse` and not `admin` sees the
buttons and is refused by the policy when they press one — which is the right outcome, because
whether the policy permits something is the policy's answer to give, not the page's to guess.

That is the point of serving it from the broker rather than giving it a back door. The alternative —
a console with its own notion of an administrator and its own path to the queue manager — is the
second gate the previous section is about.

#### Signing in to the console

The console used to have no form. It was served behind Basic like everything else, so that the
browser's own dialog would ask and then attach the password to whatever the page went on to request.
That was one thing fewer to get wrong, and it had a fault nobody could work around: a browser goes on
attaching it until it is closed, so **there was no way to sign out**, on a page with a button that
deletes a queue. It also showed anybody who had not signed in a blank page behind a grey box.

Now the page's three files are given to anybody, since one of the things they draw is the form, and
they are the same in every copy of a release. `POST /api/v1/session` takes the `Authorization` header
a script would send, through the same check, and answers with a cookie:

| | |
|---|---|
| What it stands for | A verification that happened. The session holds the principal and its roles, and each request is still put to the policy. |
| What it is | 256 random bits. The broker keeps a digest of them, so a heap dump signs nobody in. |
| Who can have it | `HttpOnly`, so no script; `SameSite=Strict`; and over TLS `Secure`, under a `__Host-` name. Its name is new at each start, because a browser does not keep the cookies of two ports apart, and two brokers behind one host name would sign each other's people out. |
| How many | Twenty for each person. The one of theirs longest unused gives way, and never somebody else's: any account can open them, and one that may only look must not be able to sign an administrator out. |
| When it ends | Signing out; thirty minutes unused; twelve hours however busy; the broker stopping; the user file being re-read. |

**A reload of the user file ends every session, the one that asked for it included.** An account that was
taken away has to stop working then, and not whenever its owner next closes a browser. A client's
connection is looked at by itself, because ending it interrupts an application; ending a session costs a
person one more sign-in.

**A request is the page's or a script's, never something of both.** The page puts
`X-RelayMQ-Console` on everything it asks, holding the id of the session it was opened with. With it,
only the cookie says who is asking, and only if it is that session's; without it, only
`Authorization` does. The first half is what makes signing out work in a browser that was once
asked by its own dialog, and still attaches the answer. The second is what makes the cookie no use to
another site, which can have a browser send a cookie and cannot have it add a header. And the id is
for two tabs, which share one cookie: without it, a page opened as a watcher went on under that name
with an administrator's rights as soon as one signed in beside it. The same id is the `session=` of
every line the audit log has about what was done there.

The page never offers a password to a broker that would refuse it for how it arrived. An unencrypted
port says so before anybody types, because a password that is refused has crossed the network all the
same.

#### Four paths, served from a list

`/`, `/index.html`, `/console.css` and `/console.js`. Nothing from a request is ever joined with a
resource name: the path is looked up in a table of four, and anything else is `404`.

Every static file server that builds a resource name from a request has the same bug waiting in it,
and it is always written the same way — somebody sanitises `..`, somebody else notices `%2e%2e`, and
a third person finds that the classpath will happily hand over a resource from a different jar
entirely. Adding a file to the console means adding a line to that table, which is the cost of there
being no way to ask for a file nobody meant to serve.

The files are read into memory at startup, so a jar packaged without its console is a broker that
refuses to start rather than one with a blank page nobody finds until they need it. They go out with
an `ETag` taken from their bytes — not their timestamp, which differs between machines — and
`Cache-Control: no-cache`, which together mean "ask every time, but keep what you have if nothing
changed". Letting a browser hold them for an hour instead would mean an operator who has just
upgraded a broker reading last version's console against this version's API, which is the sort of
problem that gets diagnosed as a broker fault.

#### What it will not do

It never builds a row with `innerHTML`. Queue names, subscription names, topic filters and selectors
all come from whoever connected, and a broker whose console runs a queue name as markup has handed
the browser to anybody who can create a queue. Everything goes in through `textContent`, and the page
is served under a content security policy that forbids everything it does not need — which it can
afford, because it was written to need nothing: no inline script, no inline style, no fonts, no
images, and no host but the one it came from. The mark beside its name is drawn in the page.

It never shows a number without saying when it was true. A refresh that fails puts a banner at the
top and changes the bar from "Live, as of" to "Not updating, last reached", leaving the previous numbers on screen
rather than blanking them: figures that stopped being true ten minutes ago are worse than none, but
only if nothing says so. A broker that has stopped answering without closing its connections counts as
a failure after ten seconds. A write has no such limit, since one that was given up on may still have
happened.

It never lets a refusal be wiped by the clock. A refusal of something you asked for stays on screen
until you act again — another button, or Refresh — because the page reloads itself every five
seconds and a refusal a timer erases is a refusal nobody reads. That is exactly the case of pressing
Purge, being told no, and being left looking at a page that resembles one where the purge went
through.

It never asks "are you sure?" without saying how much. A confirmation names the queue and the number
of messages that will be deleted, because the number is the entire reason to ask. The question is the
page's own rather than the browser's, so its button can say "Purge queue" where the browser's says
"OK", and Cancel is what Enter presses until somebody chooses otherwise. It cannot be agreed to in its
first half second, because in a narrow window the second press of a double click on Purge lands on it.

It never cuts a name short. A long one wraps, and a table too wide for its window scrolls by itself:
two branches of one distributed transaction can differ in their last few characters alone.

### Reloading security

`reload-security` re-reads the user file and the policy file, and then [the certificate](#tls). Each is
all-or-nothing and they are independent, so a broken policy file leaves the old policy in force rather than taking the users
down with it. A file that no longer parses is refused with its name and line number, and the answer
says that what was in force from it still is. The user file is read first, so a mistake in the policy
file leaves the new users in force, and whoever they turn out is disconnected all the same.

The new policy governs the next request of every session that is open. An AMQP client makes no requests,
only messages down a link it attached once, so there it governs the next message or settlement, and
[closes the link](#security-is-the-same-gate) if that is no longer allowed.

**A user whose line in the user file has gone or changed is disconnected**, on both protocols, and may
sign in again if there is still something to sign in with. Everybody else's connection is left alone.
Up to 0.3.2 a session kept the identity it signed in with for as long as it stayed connected, so that
somebody taken out of the file went on with the roles they had. Any change to the line counts, a new
password included: a password is often changed because somebody has it who should not.

A native client is told `AUTHENTICATION_FAILED`. An AMQP connection is closed with
`amqp:connection:forced` and not `amqp:unauthorized-access`, which Qpid's failover takes for the end of the
matter: a client whose user has only been given another role would have stayed away until somebody
restarted it. One that may not come back finds that out when it tries.

That reaches the brokers of a cluster too, which sign in to each other as users. Changing the password of
the user a replica signs in as ends its link, and it cannot return until it is restarted with the new
one. Add a second user with the same role to the user file of every broker and reload each of them, since any
of them may lead and all of them are asked for votes. Then move the replicas to it one at a time, and then
remove the first.

### Upgrading

An upgrade is stopping the broker, replacing the release, and starting the new one on the same data
directory. There is no migration step and no tool to run.

```bash
kill <broker pid>                               # a clean stop; a hard kill is survived too
cp -a relaymq-data relaymq-data.before-upgrade  # the way back, should one be wanted
tar -xzf relaymq-<new>.tar.gz
relaymq-<new>/bin/relaymq --data ./relaymq-data ...   # the same flags as before
```

What has to match what:

| | Rule | A mismatch is |
|---|---|---|
| Data directory | A release opens a directory written by any earlier release, back to 0.1.0. | An older release pointed at a directory a newer one has written to refuses to start, says so, and leaves the directory as it found it. |
| Clients | A client and its broker have a wire protocol version in common. Each release speaks a range, and they use the highest both know. | `UNSUPPORTED_VERSION` at connect, naming both ranges. |
| Brokers in a cluster | The same, and a follower reads the log format its leader writes. | A replica that is sent nothing, keeps what it has, says why, and catches up once it is upgraded. |

[`CHANGELOG.md`](CHANGELOG.md) states, for each release, the log format it writes and the protocol
versions it speaks. Where neither has changed, as between 0.1.0 and 0.1.1, the releases are
interchangeable in both directions as far as formats go, and what follows about formats does not apply.
A release may still ask for something else, as 0.3.4 does before [going back](#going-back) from it, and its
entry there says so.

#### Nothing is migrated

Every log segment carries a format version in its header. A release reads every version from the
oldest it supports up to its own, **where the segment lies**: an older segment is replayed as it
stands, pruned when its time comes, and never rewritten. What a newer release will not do is append
to it. Its first write starts a new segment stamped with its own version, so a header always says
what the newest record beneath it may contain, and a log in the middle of its life is simply some
older segments followed by some newer ones.

The alternative was a migration tool, and it was not built on purpose. A tool is a second program
that reads the log, to be kept right alongside the first; a step an operator can skip, or run twice,
or run halfway; and a window in which a data directory is neither one thing nor the other with the
broker down for the length of it. Reading in place has none of those. The code that recovers an old
log after an upgrade is the code that recovers any log, and an upgrade takes as long as a restart.

It works with one decoder, and not a table of them, because of how a record is allowed to change:

- A record type's number is never changed or reused.
- A field is only ever added to the **end** of a record, and read with a default where an older
  record stops short.
- A record whose shape has to change in any other way becomes a new record type, and the old one
  goes on being decoded for ever.

So a newer decoder reads an older record without knowing it is older. That device was already here —
a delivery key and the abandoned-delivery counts were added to records that way before anything was
released — and until now it was the whole of the upgrade story. It is only half of one.

#### The half that was missing: an older release reading a newer log

Appending a field is safe for the newer reader and silently wrong for the older one. A release that
has never heard of the field reads the fields it knows, stops, and carries on, and whatever the
field meant is dropped with nothing said. That is the direction a rollback travels in, and the one a
broker left behind in a rolling upgrade travels in, and before this nothing stood in its way: the
format version was raised only for a change an older build could not *parse*, which is exactly the
case that needs no help, because that build already stops.

So the version is now raised for **any** change to what a broker writes beneath its data directory,
parseable or not, and two things enforce it:

- **An older release refuses a newer segment at its header.** It checks every header before it
  replays a single record, so a directory it is going to refuse is refused untouched — not even a
  torn tail trimmed. The message says the directory was written by a newer release, names the
  format, and says nothing is wrong with it:

  ```
  relaymq: .../wal/log-00000000000000000512.seg: written in log format 2 by a newer release of
  RelayMQ than this one, which reads format 1. Nothing is wrong with the data directory and this
  release has not changed it; start it with the release that last wrote to it, or a later one.
  ```

  It is not reported as corruption, and it used to be: the same exception as a failed checksum.
  The difference is what somebody does next. A corrupt log sends them to a backup; this one needs
  the right release started and nothing else.

- **A record with more in it than the decoder reads is refused, not read short.** This is the net
  under the first: a segment's header is a statement by the build that wrote it, and a record with
  bytes after its last field is the evidence that the statement and the build disagree.

#### Going back

A newer release that has started and stopped without writing a record has left the log as it found
it, and the older one opens the directory as before. That is true and not something to plan around:
a broker with clients writes within the second.

Once the newer release has written in a newer format, the older one refuses the directory, and
**the way back is the copy taken before the upgrade** — with whatever has happened since lost, which
is what going back means. 0.1.0 and 0.1.1 predate the message above and word it less helpfully; given
a directory in a format they do not know they stop with

```
relaymq: ...log-00000000000000000000.seg: log format version 2, this build understands 1
```

which was checked by handing the published 0.1.0 archive such a directory. It refuses, exits 2, and
leaves the segment byte for byte as it was.

**Producers that settle in two steps** (`rcv-settle-mode: second`, over AMQP) need one thing more when
going back to 0.3.2 or earlier: have them settle what they have open, or close their links, first. The
older release opens the directory, but looks for claims under a name the newer one no longer uses. A
delivery resent across the change is stored a second time, and its claim is left with nobody to release
it. The same is true of putting names to users who were anonymous, or renaming one: the claims are
under the old name.

A claim left behind like that is not harmless later. If the newer release runs again, or the user gets
the old name back, it still stands for a message sent long ago. A new message under the same tag is
then answered as a resend: accepted, and not stored. Before such a producer sends anything, have it
attach each of those links and close it again, which gives up whatever was kept.

#### A cluster

One broker at a time, **followers first and the leader last**, each allowed to catch up before the
next is stopped. Clients before, during or after: they agree a version with whichever broker they
reach, and again each time they reconnect.

A replica upgraded to 0.2.0 while its leader is still 0.1.x may take half a minute to begin catching
up, if a run of large messages was written while it was down. A 0.1.x leader that has more than a
frame's worth to send sends nothing, and the replica has to find that out by waiting for an answer
before it asks for less. Between two brokers of 0.2.0 it does not arise.

Replication ships the leader's bytes, so the two directions are the two above:

- An upgraded follower behind an older leader stores that leader's records in its own newer
  segments. A newer decoder reads an older record, so there is nothing to it.
- An older follower behind a newer leader is the one that must not carry on, and it cannot be relied
  on to notice. A record type it does not know stops it. A field added to one it does know does not:
  it would read the record short, store it, and be counted as holding it. So each fetch says which
  log format the replica reads, and **the leader refuses one that reads less than it writes**, with
  `LOG_FORMAT_UNSUPPORTED`, before it says anything a replica acts on. Nothing is sent and nothing
  is discarded. The replica goes on asking, counts for nothing towards a write's majority in the
  meantime, and catches up once it is upgraded. A 0.1.x replica has no way to say which format it
  reads, and is taken to read the one it writes, which is format 1.

**A broker also does not count the votes of brokers that could not follow it.** One that writes
format 2, among others that read format 1, could win their votes and then not keep one of them. It
would lead nobody, and the record that opens a leadership would have put its log ahead of theirs, so
that none of them could be elected instead. It leaves the leading to an older broker until enough of
them have been upgraded. Counting fewer votes than were given can cost an election and cannot make
two leaders.

No release has changed the log format yet, so none of the last two paragraphs has had to happen.
**The first one that does has a condition to meet first**, and it is written here because it is a
decision and not a test. With only what is described above, a cluster in the middle of that upgrade
is worse at losing a broker than one that is not: once the upgraded brokers are a majority and one
of them leads, the older ones follow nobody, so the loss of an upgraded broker can leave no majority
until the rest are done, although most of the cluster is running. A two-broker cluster can get there
by upgrading its leader first and losing nobody. So the release that raises
`LogSegment.FORMAT_VERSION` should have a leader go on writing the old format until every member has
said it reads the new one. Every member already says it, in every fetch and vote.

And during such an upgrade **do not promote by hand**. `relaymq-admin promote --force` on an
upgraded broker takes an epoch nobody voted for, and older brokers that cannot follow it cannot
learn of it by following it. An election that asks a broker already in the epoch leaves that epoch
alone, which covers every case where the promoted broker can be reached, and not the one where it
cannot.

#### What holds this to its word

Every test of the record format before this one encoded a record with the build under test and
decoded it with the same build. That finds a decoder that disagrees with its own encoder, and is
blind to the failure an upgrade actually meets, where the two are a release apart. Two suites now
read what something else wrote, and one stands in for the releases that do not exist yet:

- **`ReleasedFormatTest`** decodes twenty-two records — every record type, with every property
  type — and a consensus file, as the jars in the published 0.1.0 archive encoded them. The
  fixture was produced by running `ReleasedRecords` with those jars on the class path and nothing
  of this build's but that one class. It also checks the converse: that this build, which calls its
  format 1, writes exactly the bytes 0.1.0 did. Append a field without raising the version and that
  is the assertion that fails, with the reason in its message.
- **`UpgradeFromReleaseTest`** starts this build on a data directory the 0.1.0 broker wrote: the
  published archive, started from its own script, driven by its own client, and killed with
  `kill -9` while that client was still connected and holding a message. It expects five queues
  and not the sixth that was deleted; the in-flight message back at the front and not counted as a
  redelivery; properties as the types they were put as, found by a selector; a 100 KiB body read
  back out of the old segment; two transactions still prepared, one then committed and one rolled
  back; two subscriptions with their backlogs, still filtering as they were told to; and a
  dead-lettered message, with the queue's rule still sending the next one after it.
- **`LogFormatVersionTest`** is the two releases a single-format codebase does not have. The format
  a log writes is a parameter, so each test opens one directory as a build writing format 1 and
  again as one writing format 2, and sees what an upgrade and a rollback would.

A fixture is never regenerated with a later build. One that a current build wrote proves a build can
read itself, which is what there was already. When a release changes the format, its archive is
used to write its own fixtures, once it is published, and `ReleasedRecords` and `ReleasedDirectory`
carry the commands.

The wire protocol is held to its word in the same way, and in one more:

- **`ReleasedFramesTest`** reads and writes 97 frames as the published 0.1.0 jars encoded them:
  every command, every answer, every error code. Version 12 is whatever that file says it is.
- **`LogFormatInterlockTest`** puts a leader of a later log format, which is this build with a
  different number, in front of replicas that read an earlier one, or cannot say which they read.
- **`.github/scripts/interop-test.sh`** is the only check here with somebody else at the other end.
  It downloads the last published release and runs it: its client through every operation against
  this broker, this client against that broker, and then three brokers of it replaced one at a time
  by this build, with a client writing throughout. On the way the leader is killed with the cluster
  half upgraded, so that both releases vote in one election; each release is made to lead the other;
  and eighteen messages of a mebibyte each are written while each follower is down. It ends by
  reading everything back and comparing it with what was acknowledged. CI runs it on Linux for every
  push, and a release is not published without it.

**What is not tested** is two real log formats in one cluster, because only one has ever been
released.

## Availability

A **cluster** of brokers: one leads, the rest follow it, and when the leader dies the survivors
elect another without anybody being woken up. Every member is given the same list of members,
including itself — that list is what each of them counts a majority against.

```bash
# The same three flags on all three brokers, only --broker-id differing.
echo "$REPLICA_PASSWORD" | relaymq \
  --data /var/lib/relaymq/qm1 --port 7999 \
  --users users.txt --policy policy.txt --tls-cert cert.pem --tls-key key.pem \
  --peer broker-1@mq1.example:7999 \
  --peer broker-2@mq2.example:7999 \
  --peer broker-3@mq3.example:7999 \
  --broker-id broker-1 \
  --replica-user replica --replica-password-stdin --leader-trust ca.pem
```

```
cluster: 'broker-1' of 3 (broker-1@mq1.example:7999, broker-2@mq2.example:7999,
         broker-3@mq3.example:7999); a write must reach 2, and an election needs the same
```

```
$ relaymq-admin --user operator replication
FIELD             VALUE
----------------  ------------------------
role              leader
state             leader
epoch             2
log ends at       33 (epoch 2)
leader            broker-2
cluster           3 brokers, majority of 2
voted for         broker-2
minimum replicas  1
accepting writes  yes

REPLICA   ACKNOWLEDGED  BEHIND  LAST CONTACT  CAUGHT UP
--------  ------------  ------  ------------  ---------
broker-1  33            0       0s            yes
broker-3  33            0       1s            yes
```

The roles can also be **assigned** instead of elected, with `--role leader` / `--role follower
--leader HOST:PORT`, which is milestone 7's arrangement and is still supported: see
[Promotion by hand](#promotion-by-hand) for when that is the one you want. Everything in the three
sections that follow is common to both.

### Shipping the log, not the state

A follower receives its leader's log records **byte for byte** and applies them in order, which is
the same thing recovery does to the same bytes. There is no second code path that builds a replica's
state and could disagree with the one that builds a recovered broker's: a replica is a broker that
has recovered up to the record it last received. That is why the log was built as an ordered,
segmented, replayable sequence from the first milestone.

Replication rides the **ordinary protocol on the ordinary port**, so it inherits TLS, authentication,
authorization and audit rather than needing its own versions of all four. A replica authenticates as
a user and is granted `replicate` on `$broker`:

```
replica:$broker:replicate
```

`replicate` is a permission of its own and is **deliberately not implied by `admin`**. It is the
broadest read the broker grants — the log holds every message that has passed through, so a caller
who can fetch records can read every queue whatever queue permissions they hold. A wildcard never
matches a name beginning with `$`, so no pattern can grant it by accident.

#### A follower decides nothing

One thing recovery does is not for a replica. At the end of a leader's log, a transaction with no commit
record never will have one, and what was in it is thrown away. At the end of a follower's log it means
that the leader has not committed it *yet*. Until 0.3.2 a follower that restarted threw it away all the
same. The commit then arrived, found nothing to apply, and was counted as done: the messages were in the
replica's log and on none of its queues, and it reported itself level with its leader. Had it been elected
they would have been missing until the next restart, which replayed the log from the start and found them,
unless a prune had been there first. A comment in `recover` said that this did not happen. It was found by
reading that comment and writing the test for it.

A follower now keeps what is open or prepared, through a restart and through the repair of a log that had
diverged, until the leader's record says how it ended or a promotion makes the question its own. That goes for a
branch it prepared itself, while it led: it is held like any other once there is somebody to follow, as
[the next section](#what-a-leader-has-in-hand-when-it-stops-being-one) says.

Keeping them needs an end as well. A leader that is killed, or is replaced, drops what was open and writes
nothing about it, so a replica would hold those records for good and wait for an outcome that is not
coming. Worse, ids are numbered from what is in the log: once a prune had taken the abandoned transaction
from the leader's, its number was given out again, and the commit of the new one put both on the
replica's queues. So a prune now writes down how far the numbers have got, as the rollback of one that
nobody was given: a record that changes nothing, and that every release can read. And a record that begins
a **later epoch** says that everything open before it is over, so that is where a replica gives up on it. A
prune says the current epoch over again and ends nothing.

Not quite at once, for the sake of one kind of log. A broker that had voted in an epoch, never heard from
its leader and was then started by itself used to state *that* epoch when it pruned. In such a log a
later epoch begins that nobody led, in the middle of a transaction that goes on, perhaps with more
messages, and commits. So what was open is only marked (`superseded`), and dropped when one more epoch begins
or when this broker leads. That bounds it by what one leader left open. It was first thought to be all that
was needed, on the argument that a number comes back only with a leader that started later, and so with
another epoch. A review found two ways round that: a broker that begins no epoch, because it was started by
itself for a while, and one whose first epoch came after the transaction. Hence the number in the prune. A
prune now also states the epoch its last record was written in.

#### What a leader has in hand when it stops being one

A write is logged under the lock, forced with nothing held, and applied afterwards. A broker may have been
told that somebody else leads in between, and until 0.3.2 it went straight on to follow. Its log was cut
back, its queues were rebuilt from what was left, and then the apply arrived and did what it had to do to
queues it knew nothing of. A commit whose own record had just been cut away took a message off a queue that
the log says is on it. A replica now finishes applying what it wrote before it touches its log on anybody's
word, whether that is to add to it, cut it back or start it again. It writes nothing as a follower, so the
wait has an end.

The body cache was left over as well. It goes by message id. Ids start again when the log is cut back, and
the next leader had given the same ones to other messages. The queues were cleared and the cache was not,
so a broker elected a second time could hand out a message with the body of one that had never been
acknowledged to anybody. Reading a body from the log checks that the record is that message's own. A cache
hit never got that far. `BodyCache.clear` was there all along, with a comment saying that it was for this,
and nothing called it.

Looking for what else there was turned up a whole class of it. A leader has things that are in no log:
messages on a queue that is not persistent, subscriptions that are not durable, the lease on every message
a consumer has, a branch prepared with nothing in it that needed logging. A broker that stepped down with
its log intact kept all of them, and followed a leader who had never heard of them and was handing out the
same numbers:

- A message on a non-persistent queue had an id that the new leader gave to a persistent one. Consuming
  the first, once this broker led again, took away the pin that kept the second in the log, and a prune
  could then delete a message that nobody had received.
- A subscription outlived its queue when the log was repaired or reseeded, and from then on every
  publication that matched it failed.
- A message the new leader sent to the back of the queue after a rejection was not found where it was
  looked for, because here it was still leased, and the attempt was not counted.
- A branch in no log had an id the next leader used again. Taking over once more ran into it and failed.

They have one cure. The first record from another leader has the broker forget everything and read its own
log from the start (`rebuildFromLog`), which is what restarting it would have done, and the only state from
which following is known to work. The first record and not the moment it steps down, because a broker that
lost its majority for a second is often the one elected next, with nobody else having led. It then still
has its non-persistent messages.

An AMQP connection that was open all this while is closed, with the leader's name (`onForgotten`). A client
that sends anything to a follower is told that already. A consumer that only waits sends nothing. It would
sit on a subscription that is not there, and what it said later of a message it still had would be about
whichever one had been given that id since.

It costs one replay of the log, with the queue manager's lock held, at the first record after a step-down.
Startup costs the same, and pruning bounds both. The replica fetches nothing meanwhile. Where its leader
has no other to make a majority with, that leader takes no writes either once the replica's lease has run
out (ten seconds, by default). If the log takes longer still to read, by twice the election timeout (six
seconds more), it stands down and there is another election. If the log cannot be read the broker keeps trying, and does not lead on half of
its queues.

### The follower asks

The follower fetches; the leader never pushes. `fromSequence` in a fetch is both the request and the
acknowledgement: a replica asking for record *N* has said it holds everything below *N* on disk,
because it would not ask otherwise. There is no second message to be lost, delayed, or sent
optimistically, and so no way for a replica's reported position to run ahead of its real one. A
broker that over-reports a replica is a broker that acknowledges writes which have not been
replicated.

A caught-up fetch is **parked** rather than answered empty, so a replica costs one held request
instead of a poll, and a write reaches it as soon as it is logged. Parking is a registration, not a
blocked thread — see [Threading](#threading) for why that distinction cost a bug.

#### Finding the record it asked for

A sequence number says how many records come before one and not how many bytes, and the file has no
table of contents. Through 0.2.0 the leader counted frames from the start of the segment, one read of
eight bytes each, and did it holding the log and the lock over every queue. That was written down here
as slow, 13 ms with two thousand records in the segment and 114 ms with twenty thousand. What had not
been measured was who else was waiting: with one replica catching up in a segment of a hundred and
fifty thousand small messages, eight producers that managed 3,600 puts a second between them managed
**six**.

The leader now remembers where a record begins every 64 KiB, and counts from the nearest. It learns
the places as it appends and as it recovers, both of which know them already, and keeps them in memory
only: sixteen bytes for each, 256 KiB for a gigabyte of log, no second file to disagree with the first
and no change to the format. The read is of 64 KiB at a time and not eight bytes. And it is made
holding nothing, neither the lock nor the log, and so is the force that has to come before it.

| | 0.2.0 | now |
|---|---|---|
| Fetching the newest of 2,000 records | 9.6 ms | 0.5 ms |
| Of 20,000 | 86 ms | 0.9 ms |
| Of 150,000 | 451 ms | 0.3 ms |
| Eight producers, nobody catching up | 3,626 puts/s | 3,842 puts/s |
| Eight producers and a replica catching up | 6 puts/s | 4,049 puts/s |
| That replica | 2,368 records/s | 655,104 records/s |

One run on one Windows laptop, through the queue manager with no network, so the last row is what the
leader can hand over and not what a follower can store. It is the first two columns that compare.

Two things have to be right for this to be safe, and both would fail silently, because a replica
numbers what it is sent by counting:

- **The place has to be exactly right.** A frame read from one record along is intact and decodes.
  So a place is noted only by whoever has just numbered that record, and a segment that is cut short
  has its places learned again from the file. `ReplicaReadTest` reads from every position there is
  after every kind of change to the log.
- **The log may change while it is being read.** An append only adds to it, and a pruned segment is
  simply missing. A truncation is the dangerous one: a broker that has just lost an election cuts its
  own log back and writes the new leader's records where the old ones were. Truncations are counted
  before they touch anything, and a read that finds the count has moved returns nothing. The answer
  goes out only if the broker still leads in the epoch it led in when the two logs were compared.

Every answer carries `leaderNextSequence`, where the leader's own log ends. Divergence is therefore
noticed on the **normal path** rather than on an error path: a replica whose log is longer than its
leader's holds records that exist nowhere else — it followed a leader that was superseded, or was
promoted and then demoted — and truncates them. Byte-identical shipping is what makes that reasoning
sound: a follower never writes a record of its own, so two logs cannot differ anywhere they both
have records.

### Reseeding a replica

A replica that is down long enough falls off the end of what the leader can send it. The cluster
keeps working — two of three is still a majority — and in working it acknowledges messages and prunes
the records away. When the replica comes back it asks for a record that exists nowhere, and no number
of records the leader still holds would catch it up.

Until this existed, that replica was finished. The leader refused its fetches with
`INVALID_ARGUMENT`, and the README told an operator to stop the broker, empty its data directory,
copy the leader's, and start it again. Three places said so. A broker that can tell you exactly what
to do, and then makes you do it by hand, has written down a bug report rather than solved a problem.

Now the leader answers that fetch with **`Reseed`**: *my log begins at sequence B, whose epoch is E;
start again from there.* The replica discards everything it holds, renumbers its empty log to begin
at B, writes E as its epoch floor, and fetches from B as though nothing had happened. No operator,
no downtime, no copied directory.

#### A pruned log is already a snapshot

This is the part worth the attention, because the obvious design is the wrong one. The obvious design
is a snapshot: a second serialisation of the broker's state — queues, live messages with their bodies,
in-flight leases, claimed deliveries, counters — with a writer, a reader, a chunked transfer protocol
and a version number. Raft describes exactly that, and most implementations build it.

It is unnecessary here, because **pruning already produces one.** Before a prune deletes anything it
rolls a fresh segment and re-states, into that segment, the epoch, the membership and every
persistent queue's definition. What survives is therefore a header describing the whole world
followed by the records that have happened since — a snapshot and a tail, written in the ordinary log
format. Shipping it needs nothing the replication path does not already do, and installing it is
replay, which is the only way this broker ever builds state.

So reseeding adds no format, no installer and no second code path. `reseedFrom` installs nothing: it
empties the broker and renumbers the log, and the state arrives afterwards as ordinary records
through `applyLogRecord`, the same method recovery and replication use. The alternative would have
been a second encoding of the same state and a second way to get it wrong, in the one part of the
system where being wrong means losing messages.

The piece that made this possible was already built for another reason. Pruning leaves a log that
starts above zero, so the **epoch floor** — the sequence the log begins at and the epoch of that
record — already existed, written down because the records that would otherwise say are the ones
pruning deletes. That is Raft's `lastIncludedIndex` and `lastIncludedTerm` under another name. A
reseed writes a floor it was given rather than one it worked out, and everything downstream of a log
that begins above zero already worked.

#### What makes it safe to discard a log

The vote restriction, and nothing else. A broker cannot win a leadership without holding every
acknowledged record, so anything a replica holds that the leader does not was acknowledged to nobody.
Discarding it loses no message any client was ever promised.

The instruction is therefore the most dangerous one in the protocol — it tells a broker to destroy
its log — and it carries the leader's epoch for that reason. A replica refuses a reseed from an epoch
below the one it holds, exactly as it refuses records from one. A superseded leader coming back from
a partition cannot talk a healthy replica into wiping itself.

Two further guards sit in the core. The base epoch must be a real epoch — zero means *nobody knows*,
and a floor of zero would be the answer to every agreement check that log ever faces. And it cannot
be later than the leadership asking, which would mean records from a future that leadership has not
reached.

The membership is deliberately **kept** across a reseed. It is not evidence from the log being
discarded; it is the broker's belief about who the cluster is. Dropping it would stop the broker
voting in the election the cluster may need while it is catching up, which is the opposite of what a
rejoining replica is for. The leader re-states the membership into its surviving log anyway, so the
belief is replaced within a batch or two.

#### The bug this found: agreement at a log's own base

The first version worked and then sat still. The replica reseeded to the leader's base and stopped
there, for ever, and the integration test showed both brokers parked at the same sequence.

The agreement check asks the leader to date the record *below* the position a replica wants. At the
leader's own base there is no such record — the ones that said are precisely the ones it pruned — so
the leader could not confirm agreement, treated the fetch as a disagreement, and sent the replica
back to the base it had just arrived at. A loop with no exit, and nothing in the unit tests could see
it: each half was correct and the pair was not.

The fix is to recognise that there is nothing there to disagree about. A replica asking from the
leader's base, claiming it holds nothing below it, agrees with a leader that holds nothing below it
either — the same argument that makes sequence zero unconditionally agreed, applied to a log that
legitimately starts higher.

The claim of nothing is what makes it safe, and it is the replica's own statement. A replica that
*does* hold records below the base can date them and names a real epoch, so it fails that test and is
reseeded — which is right, because a prefix neither side can check must be discarded rather than
assumed. The two cases look identical from the leader's side and are separated entirely by what the
replica says about itself.

#### What it changes about adding brokers

A broker joining a cluster starts with an empty log at sequence zero, so until now
[changing who is in the cluster](#changing-who-is-in-the-cluster) only worked on a cluster young
enough to still hold its whole log: `add-broker` refused a broker that could not catch up, and on any
cluster that had pruned, no broker ever could. That limit is gone. A joiner is told to reseed on its
first fetch, renumbers itself to the cluster's base, and catches up from there.

### Epochs

Every leadership has an **epoch**, which rises by one with each promotion and is written to the log
as an `EpochBegin` record. A replica adopts a higher epoch from the first batch a new leader sends
it, and refuses records from a lower one. That is what fences a superseded leader: once a replica has
heard from epoch 3, nothing epoch 2 says is applied, so a leader that comes back from a partition
cannot write into a log that has moved on.

**What a replica discards is what its leader never had, and nothing else.** Records the two share may
have been acknowledged on the strength of both, and until a replica has fetched them again only the
leader holds them. Two logs that disagree at a position do so in one of three ways:

- *The leader's epoch there is the later.* The replica has none of it, and goes back to where it
  began.
- *The replica's is.* The leader has none of that one, and only the replica knows where it began, so
  it is told to discard its last epoch and to work out the rest. Until 0.2.0 it was sent back to where
  the leader's epoch at that position began, which could be the beginning of the log.
- *They are the same number, and two brokers led it.* An election cannot do that. A promotion by hand
  can, and so can two brokers started as fixed leaders, because each takes the epoch after its own
  without asking anybody. The logs then looked alike and were spliced together. Now a fetch says who
  led the replica's last epoch as well as its number, and a forced promotion takes an epoch after the
  latest the broker has been told of.

A replica that holds more than its leader is cut back to where the leader ends. No replica that
disagrees is counted as holding anything until it has asked again and the two agree: the position it
is sent back to is only where to ask about next, and for one that held more than its leader that is
the very end of the log, where every waiting write would have been acknowledged. `ReplicationTest`
puts two brokers through leaderships in any order, some of them by hand, and requires after each
exchange that the replica kept every record the two had in common and none besides. A 0.1.x replica
or leader exchanges neither the name nor the instruction, and is treated as it always was.

### Write concern

`--minimum-replicas N` makes the leader hold a `put`, a publication, a `commit`, or any of the three
commands of a two-phase commit until *N* replicas hold the record, whichever protocol it came in by.
Without it, replication is asynchronous: the leader acknowledges from its own disk, and a failover
loses whatever had not been fetched yet.

Two separate checks, before and after:

| Check | When | Refusal |
|---|---|---|
| enough replicas **in contact** within the lease | before the write | `NOT_REPLICATED`, in a millisecond |
| enough replicas have **received** this write | after the write | `NOT_REPLICATED` after the timeout |

The first exists so that a leader which has lost its replicas refuses quickly and plainly, rather
than accepting the work, forcing it to disk, and refusing it ten seconds later having already written
it. The second is the real guarantee. A refusal there does **not** mean nothing happened: the record
is on the leader's disk, and the client was simply not told it was. The client is right to retry, and
at-least-once has always allowed for that. The alternative — telling a client its message is safe
when it sits on one disk that is about to be failed away from — is worse.

**A write does not go on waiting past the leadership it was made in.** All that is waited for is a
number, the end of the log when the write was made, and a successor's records may take that number on
this broker too. A write still waiting when its broker stopped leading could be acknowledged because
a replica had reached the same place in a different log, if the broker led again within the ten
seconds. It is now answered `NOT_REPLICATED` as the leadership ends, which is also ten seconds
sooner than the client would have heard.

Acknowledgements are **not** held for replicas. An ack that does not reach a replica means the
message comes back after a failover, which at-least-once already allows for, and making every ack
wait for a network round trip would double the cost of consuming for a guarantee nobody was given.
Queue definitions are not held either: a replica cannot receive a message without having received
the definition that precedes it in the log, so definitions catch up on their own.

**There is one wait, and every listener asks it.** Up to 0.3.4 it was in the native dispatcher and
nowhere else. An AMQP transfer was accepted from the leader's disk alone, and so was a branch
committed over HTTP, because neither went through the dispatcher. It is `WriteConcern` now. It notes
the epoch before the write, registers before it checks, and asks last whether the epoch is still
led.

What a client is told when the wait ends badly depends on the protocol. A native client gets
`NOT_REPLICATED`. An AMQP transfer is `modified` with `delivery-failed`: `rejected` makes clients
drop a message, and `released` says nothing was done with it. A discharge has no such outcome.
Qpid's client reports any rejection of a commit as a rollback, and takes `modified` and `released`
for success, so the coordinator is detached with an error instead. When the leadership ends, the
connection is closed with everything on it unsettled. Whenever the broker closes a connection or
ends a session, for whatever reason, the coordinators with a commit waiting are detached first,
because Qpid's failover transport reports a commit cut off by its connection as rolled back.

A link is given no more credit while a thousand of its messages are unanswered. Credit used to
follow arrival alone, so with a slow replica nothing bounded what waited.

A **prepared** branch is held at both ends. The rollback of an ordinary transaction is not held,
because the next leader rolls it back whether or not it hears of it. A prepared one that it did not
hear the end of is in doubt again. "There is no such branch" is held for the same reason: it is how
a transaction manager that asks twice learns that the first time worked. So a session keeps its
claim on a branch it prepared until that answer, and not only until its first attempt to end it. The
**list** of branches in doubt waits as well: a transaction manager commits or forgets by it, and
read off one disk it could be wrong about both after a failover. A follower lists its own log
without waiting, so nothing should be decided by what a follower says.

**A new leader knows whom to wait for before anybody can see that it leads.** The registry of
replicas is given the membership, and forgets the last leadership, while the queue manager still
holds its lock. It used to be told a moment later, and a broker that had been started to join a
cluster answered a write in that moment from one disk.

In a cluster the write concern is **not a knob**. It is the same majority an election needs — two of
three, three of five — and `--minimum-replicas` is refused alongside `--peer`. Those two numbers have
to be the same one. A write acknowledged by fewer brokers than an election requires can be lost by an
election that was entitled to proceed without them, and that is precisely the failure automatic
failover exists to rule out. Leaving it configurable would mean letting an operator set the two
numbers so that they contradict each other, with the broker then promising a durability it could not
deliver.

The majority is that of the membership in force. A broker that founded a cluster of one, or was
started to join one, is configured with nobody to wait for, and up to 0.3.4 it went on waiting for
nobody after it came to lead three. A cluster of one is a majority by itself and waits for nothing.

### Electing a leader

Election is Raft's, over the fetch protocol that was already there. A broker that has not heard from
a leader for its election timeout stands for the next epoch; brokers vote at most once per epoch; a
candidate that collects a majority leads. Three rules carry the whole guarantee:

- **A voter grants at most one vote per epoch, and remembers that it did across a crash.** The vote
  is written to a small `consensus` file in the data directory and forced before the answer is sent.
  Without that, a broker could vote, be restarted, and vote again in the same epoch — two candidates
  would each count a majority and both would lead. Its vote for *itself* is the same vote. Until
  0.2.0 a candidate that voted for a quicker one while it was still asking for its own pre-votes
  went on to write its own name over that vote; now it looks again before it writes, and the file
  refuses to replace one name with another in an epoch.
- **A vote is granted only to a candidate at least as up to date as the voter.** Up-to-dateness is
  the last record's epoch first and its sequence only as a tiebreak, never the sequence alone: a
  longer log can be the *wrong* log, holding records an abandoned leadership wrote and nobody
  acknowledged. This is the rule that makes the result safe — a majority must grant the vote, every
  acknowledged write is on a majority, so the two sets intersect in at least one broker, and that
  broker will not vote for a candidate missing the write. The logs are compared twice: before the
  voter moves to the new epoch, so that a candidate that could not win unseats nobody by asking, and
  after, because a batch from the leader of the old epoch may have been arriving while it was asked.
- **A majority is a majority of the configured membership**, not of the brokers currently reachable.
  Counting the reachable ones would let a partition of two in a cluster of five elect a leader.

Which is why every member has to agree on the list. A broker whose list differs computes a different
majority, and two different majorities can both be satisfied at once -- two leaders in one epoch, the
failure everything above rests on not happening. For seventeen milestones the answer to that was to
make the list **static**: configure it identically everywhere, and change it by stopping the cluster.
It is now a log record instead, replicated and ordered like every other, and changed in two steps so
that the two lists are never both able to decide alone -- see [Changing who is in the
cluster](#changing-who-is-in-the-cluster).

**The fetch is the heartbeat.** There is no `AppendEntries`, no separate keepalive and no second
clock. A follower that fetches successfully — even when the answer is an empty batch, parked and
released by a timeout — has just heard from its leader by definition. One mechanism means there is
nothing for a second one to disagree with: a liveness signal that said the leader was up while the
replication stream was stalled would be worse than no signal, because it is the stream that matters.

**A new leader announces nothing.** It does not have to: a broker that granted its vote starts
fetching from the candidate it voted for, and if that candidate lost, the refusal it gets back is
`NOT_LEADER` naming the broker that won. The same refusal does the same job for clients. Leader
discovery falls out of the two paths that already existed, rather than being a third one that can be
missed or arrive late.

**But a belief about the leadership is a hint, not a fact.** Discovery costing nothing is what lets a
follower prefer the broker it last believed led over every other peer, and the rotation through those
peers only happens while no name is written down. So a preference that never expires is a trap, and
two shapes of it were found here by reading the code after a flaky test sent me through it. In the
first, the believed leader cannot be reached at all: the follower asks a dead port, every connect
fails, its contact clock lapses, it stands for an election the live leader refuses, it backs off, and
it asks the same dead port again. It never asks anybody who could tell it the truth -- and the leader
it stopped answering, left with no replica in contact, stands itself down after twice the election
timeout. One follower looking the wrong way costs a working cluster its leadership, and the test that
reproduces it shows exactly that: the stranded follower ends up leading epoch 3. In the second, a
`NOT_LEADER` refusal names *the refusing broker itself*, which is not a lie -- replay takes `leaderId`
from the `EpochBegin` record, so an ex-leader that is restarted comes up as a follower still naming
itself until it has fetched from somebody. Believing that answer sends the follower straight back to
the broker that just turned it away, which answers the same way, for ever, with neither able to break
the loop because each is reporting the truth as it holds it. Both clear the name instead. Being wrong
about that costs one round trip, to a peer that refuses with the right name.

**Which is what sets the election timeout.** Because nothing is pushed, a follower learns of a new
leader only by fetching from it, so the timeout has to cover a fetch cycle, an election, and whatever
the machine is doing besides — and the cost of getting it wrong is not a stall but a second election.
A follower whose contact clock lapses stands; a peer whose clock has also lapsed grants its pre-vote;
and leadership moves away from a broker that was elected moments earlier, truncating whatever it had
written alone. Every step of that is the algorithm working. The usual ratio is ten fetch cycles to
one timeout, and this broker's defaults keep it; what found the limit was this project's own test
suite, which ran three brokers in one JVM at four cycles and spent three milestones flaking.

**A pre-vote comes first.** Before touching its durable state a candidate asks the others whether
they *would* vote for it at the next epoch. A broker partitioned away from the cluster otherwise
spends that time standing for election, climbing an epoch each round; when it rejoins, its epoch is
the highest anybody has seen, and the sitting leader — which did nothing wrong — is forced to stand
down and the cluster to hold an election it did not need. A pre-vote is not recorded by the voter and
binds nobody, so a candidate that cannot win does not disturb a cluster that is working.

**An epoch somebody is already in is not contested.** Every answer to a pre-vote says which epoch
the answering broker is in. If that is the one being contested, or a later one, somebody may be
leading it, because a promotion by hand takes an epoch without asking for votes; so the next attempt
is for the epoch after. The candidate remembers what it was told and does not move there. An epoch
is moved to for good, and a follower in a later one than its leader's can take nothing from that
leader.

**Which is a state a follower can be in**, all the same: it voted in an election that nobody won, or
was promoted by force and stood down. It refuses its leader's records, and used to go on counting
their arrival as hearing from a leader, so that it neither followed nor stood, and said nothing
worse than a warning. An answer from an epoch that is over now counts as no answer. And each fetch
says which epoch the replica is in, so that a leader who hears of a later one from a member of the
cluster stands down, and an election puts everybody in the same epoch. It costs one election. A
0.1.x replica does not say, and is as stuck as it was until the next election.

**A leader that loses a majority stops.** It already stops *acknowledging* — the write concern sees
to that, and that is the part that matters for safety. After twice the election timeout with no
majority in contact it also stands itself down and goes back to following, so that it starts
answering `NOT_LEADER` and naming whoever won instead of accepting connections it cannot serve. That
second step is for client redirection, not for correctness.

**Pruning and the epoch floor.** Dating a record needs the `EpochBegin` record above it, and pruning
deletes exactly that region of the log. So one `(sequence, epoch)` pair — the epoch of the oldest
surviving record — is forced to the `consensus` file before the first segment of a prune is deleted,
and if that write fails nothing is deleted. It is Raft's `lastIncludedTerm` under another name, and
it is the only thing besides the vote that the log cannot reconstruct.

Replication is pull-based, so the two durable pieces of non-replicated state are all there is:

```
$ cat qm1/consensus
epoch=2
votedFor=broker-2
epochFloorSequence=0
epochFloorEpoch=0
```

### Promotion by hand

A cluster needs no operator, but `--role leader` / `--role follower` is still there for a deployment
that wants its own fencing agent to decide — IBM MQ's own RDQM is arranged that way, with Pacemaker
choosing who runs and MQ replicating. In that mode nobody elects anybody and failover is a command:

```
$ relaymq-admin --port 7992 --user operator promote
this broker now leads epoch 2; its log ends at 25
note: make sure the previous leader is stopped or cannot be reached by clients.
      Two brokers that both lead will both accept writes.
```

Promotion is refused unless the follower holds everything its leader had, because promoting one that
is behind discards records that were acknowledged to clients. `--force` accepts that loss and says
how much of it there is. It exists because an operator facing a leader that is never coming back may
well prefer a queue missing its last few messages to a queue nobody can reach — but it is spelled out
so the choice is made rather than stumbled into.

What a promotion does to work in progress is what recovery does, for the same reasons: transactions
the old leader left open are dropped, since no commit record means no client was told it committed;
messages that were in flight come back as ready, since a lease is consumer state and was never
logged, so they are redelivered, which is what at-least-once promises. An election does exactly the
same thing, by the same code.

On a member of a cluster that elects, `promote` always wants `--force`. Holding everything the
leader had is no protection there: the leader may be alive and acknowledging writes to the others,
whether or not this broker can hear it, and a promoted broker's log counts as the later one from
that moment on. When it next wins an election, those writes are discarded. So a forced promotion is
the one way to lose an acknowledged write in a configuration designed not to, and the cluster was
about to elect somebody anyway. It is still there, and audited, for a cluster that has lost its
majority for good.

### Changing who is in the cluster

The membership is a **log record**. That one sentence is most of the design: a record is replicated by
the mechanism that already exists, ordered against the writes around it by the same sequence numbers,
recovered by the same replay, and -- unlike a line in a configuration file -- there is a defined
moment at which every broker has it. A configuration file offers no way to change something on five
machines at once, which is why the only safe way to edit one was to stop all five.

**A change takes two records, and the first one is the point.** Suppose a cluster of three becomes a
cluster of five in a single step. There is no instant at which every broker learns of it, so for a
while some are counting three and some are counting five. Two of the old three are a majority; three
of the new five are a majority; and those two sets can share nobody. Two candidates can each be
elected in the same epoch, each counting a majority of the list it happens to hold. So the change goes
through a **joint** configuration first, naming both lists, in which every decision needs a majority
of the old list *and* a majority of the new one. Nothing can be decided by one list alone, so no two
decisions can contradict each other. Once that record is committed -- which by its own rule means a
majority of both lists holds it -- the leader writes the new list on its own, and from then on only
the new majority is needed. This is Raft's joint consensus, used in the published form rather than
one of the smaller variants because the smaller ones have footnotes.

**A configuration is in force the moment a broker holds the record, not when it is committed.** That
looks like the wrong order and is the thing that makes the scheme safe. A broker that waited for the
commit would still be counting the old majority while the leader counted the new one, and the commit
it was waiting for would be computed under a rule the two of them did not share. The cost is that an
uncommitted change can be undone by a leader that never saw it, which is the same thing that happens
to any other uncommitted record and is handled by the same truncation.

**A new broker catches up before it counts.** It is started, it fetches as a replica that is nobody's
member, and only then is it added. The reason is arithmetic rather than tidiness: adding an empty
broker to a cluster of three makes a majority three of four, and the new member holds nothing, so
every write from that instant waits for a broker that is hours of log behind. The cluster would be
correct and unavailable -- which is the failure mode an operator is least likely to expect from a
command called `add-broker`. So the leader refuses to add a broker it has never heard from, and says
what to check.

**A joining broker adopts no membership at all.** Its configuration names brokers to *ask*, not a
cluster to join, and the difference matters: a broker that adopted its seed list as a membership
would be a cluster of one that elects itself leader, in the same epoch as the real one. So it starts
with nothing, does not vote and does not stand, fetches from its seeds until one of them is the
leader, and learns the membership from the record it is shipped. Give it every broker you know of,
because a follower refusing a fetch can name the leader but not its address -- the address lives in
the membership, which is exactly what a joiner has not got yet.

**A leader can remove itself, and does it in that order.** It carries the change out and *then* stands
down, because the change needs an authority to carry it out and giving that up first would leave it
half done with nobody who knows about it. A removed broker is not stopped; it is no longer counted. It
goes on fetching, and knows from the record that it is not a voter.

**A leader elected in the middle of a change finishes it.** A joint configuration is a correct place
for a cluster to sit and a poor place for it to stay, since everything needs a majority of both lists
and it therefore tolerates fewer failures than either list alone. The broker that started the change
may be the one that died, so finishing it belongs to whoever leads now. Nothing is decided at that
point: the destination was decided when the joint record was written, and the new leader writes the
list that record already named.

**The membership is mirrored outside the log, for the reason the epoch floor is.** Pruning deletes
whole segments, and the record saying who is in the cluster is as deletable as any other. A broker
that pruned past it and restarted would come back not knowing whom to count, which is a cluster that
cannot elect anybody. So the latest membership is written to the `consensus` file as well, where
nothing is ever pruned — Raft puts the configuration in its snapshots for the same reason. The log is
still the authority wherever it has something to say, so the file is read *before* replay and
whatever the log holds replaces it.

The file alone is not enough, and [reseeding](#reseeding-a-replica) is what showed why: it saves a
broker's membership across *its own* prune, but a broker rebuilt from somebody else's log has no
useful file of its own and learns the cluster only from what it is sent. So a prune re-states the
membership into the log as well, next to the epoch and the queue definitions. A broker that came back
not knowing whom to count would be a vote short of the majority its cluster needs.

```
$ relaymq-admin add-broker broker-4 10.0.0.4 7999
adding broker-4@10.0.0.4:7999 finished; the cluster is now [broker-1@10.0.0.1:7999, ...]

$ relaymq-admin remove-broker broker-2
removing 'broker-2' finished; the cluster is now [broker-1@10.0.0.1:7999, ...]
```

Both answer when the change is **committed**, which is two rounds of agreement later than a command
usually answers. That is the honest moment to report, and it is why the command runs on a thread of
its own: waiting is the one thing that must not happen on a broker thread, since a connection is
pinned to one and a change that blocked the thread its own replicas fetch on would be waiting for a
commit it had made impossible.

### What this is not

**A cluster is safe against one failure at a time, not against a divided operator.** Two brokers
given different peer lists when a cluster is *founded* compute different majorities and can both be
elected; a broker started with `--role leader` beside a cluster that has elected one is a second
leader by construction, and `promote --force` on a member will discard whatever the elected leader has
that the promoted one does not. The consensus protects against brokers dying, not against being
configured into contradiction. Give every founding member the same list, and let the cluster promote.
After the founding the list is a log record and the file no longer decides anything, so this warning
is about the first start and about a broker added with `add-broker`, not about every restart.

**An election is not instant.** A failover costs the election timeout plus a round of votes — a few
seconds with the default of three — and during it there is no leader, so writes are refused with
`NOT_LEADER`. A client that retries sees a pause; a client that treats one refusal as fatal sees an
outage. Lowering the timeout buys a faster failover at the price of elections nobody needed.

**A newly elected leader cannot acknowledge writes immediately.** Replica positions are not durable,
so a fresh leader counts nobody until each follower has fetched from it once, and until then the
write concern refuses. Winning an election and being able to serve a write are a second or two
apart.

**A joining broker cannot be given one seed and left to find the rest.** A follower refusing a fetch
names the leader in its refusal but not the leader's address, because the address lives in the
membership and a joiner has not got one yet. Seeded with a single broker that turns out to be a
follower, it has been told a name it cannot resolve and will keep asking the only broker it can reach.
Rotating through several seeds is what finds the leader, so name every broker you know of. Carrying
the address in the refusal would fix it and would mean a second place where an address is authoritative,
which is the thing this milestone was about removing.

**There is no snapshot format, and there does not need to be one.** A broker whose log has been
pruned past what a replica needs sends that replica back to the start of its own log, which after a
prune describes the whole world — see [Reseeding a replica](#reseeding-a-replica). Raft ships a
snapshot and an installer for it; this ships the log it already has. What it does not have is Raft's
ability to bound the transfer: a reseed resends every surviving record, so it costs whatever the
leader's log currently weighs.

## Throughput

Durable messaging is bounded by one thing: how often the disk can be made to promise it has your
data. Everything else in this broker costs microseconds; an `fsync` costs a millisecond or more. So
the only way to go faster without giving up the guarantee is to **make one flush do for many
messages**.

### What it was

Measured first, because "make it faster" is not a claim anybody can check. `Throughput` in the server
test tree puts messages through the queue manager at a range of producer counts and reports what came
back:

```
CASE                           PUTS/SEC PER FSYNC   MEAN ms    p99 ms    MAX ms
durable, 1 producer                 638      1.0     1.566     3.925   116.876
durable, 8 producers                722      1.0    11.082   219.943  3225.079
durable, 32 producers               517      1.0    61.793     4.487 35773.096
unsynced, 8 producers           104,459        -     0.076     1.171    18.053
```

Three things in that table. Throughput **did not improve with more producers** — it got slightly
worse. Every put cost its own flush, whatever else was going on. And the same code with the flush
taken out ran 160 times faster, which says the disk was essentially the whole cost. The last column
is the other half of the problem: a producer could wait **35 seconds**.

### What was wrong, in two parts

**The lock was held across the flush.** Every queue manager method took one lock, the `fsync`
happened inside it, and so the whole broker queued behind one disk flush at a time. There was never a
group to commit, because only one thread was ever inside a write.

Dropping the lock for the flush is most of the fix, and it is why a durable write is now three steps
rather than one — log it holding the lock, force it holding nothing, apply it holding the lock again.
Nothing about durability moved: the record is still forced before it is applied. What changed is that
the middle step no longer excludes anybody.

**Then the appends stalled anyway**, and the measurement said so: with eight producers, seven were
waiting at the flush and every flush still covered exactly one record. The cause was not in this
code at all:

```
write, nobody forcing   :   10.8 us
write, a force in flight: 5462.5 us mean
```

A write and a flush on the same file handle do not run concurrently. An append was therefore waiting
for whatever flush was in progress — and since appends happen holding the lock, that wait became the
whole broker's wait again, one layer down. So **an append no longer touches the file**. It copies
into a buffer, and the bytes reach the operating system on the force path: one write, then one flush,
for the whole batch.

**And a third, found the same way.** With both fixed, the flush was shared — but only by one record
in five. The waiters were queued on a mutex they could only test *after* acquiring, so a thread whose
record another thread's flush had already made durable still sat there for a millisecond, while
newly arriving threads barged past it. The forcing thread now releases the monitor while it is at the
disk and the others wait on it properly, which is what turns a queue of waiters into a batch.

### What it is now

```
CASE                           PUTS/SEC PER FSYNC   MEAN ms    p99 ms    MAX ms
durable, 1 producer                 957      1.0     1.044     1.585     7.879
durable, 4 producers              1,743      2.3     2.294     6.996   123.556
durable, 8 producers              4,086      4.3     1.957     3.174    12.951
durable, 16 producers             7,542      8.3     2.120     3.378     9.472
durable, 32 producers            15,109     16.4     2.116     3.214    13.061
```

`PER FSYNC` is the number to read, because it is the mechanism rather than the machine: it was 1.0 at
every producer count and is now half the producer count. That ratio holds run to run, where the
throughput column swings by a factor of two depending on what else the disk is doing. Worst-case
latency went from 35 seconds to 13 milliseconds, which matters more than the average — the average
was never the complaint.

Over a socket, which is what a client actually gets:

```
CASE                         PUTS/SEC    MEAN ms     p99 ms
32 clients,  8 broker threads   3,495      9.037     13.740
32 clients, 16 broker threads   6,528      4.856     15.624
32 clients, 32 broker threads  12,289      2.596      7.997
32 clients, 64 broker threads  13,742      2.321      6.863
```

Which is the [threading](#threading) note in numbers: a put holds its broker thread across the force,
so the pool size is the write concurrency. With enough threads the wire path reaches about 80% of
what the queue manager can do on its own, and the remaining gap is framing and the round trip.

### What this cost, and what it did not

The window between logging a record and applying it is the only place in this broker where the lock
is deliberately let go mid-operation, so it is where the care went:

- **Records are applied out of log order.** Harmless for messages, because delivery order is
  `(priority, enqueueTime, id)` — an order over the messages themselves, not over the order they
  were inserted — so the queue sorts them back into exactly what replay would produce. Not harmless
  for an operation that clears a queue wholesale, so `purge`, `delete` and `close` wait for every
  logged record to be applied before they touch anything.
- **Each apply does what replay does.** An acknowledgement applies as the same `discard` that
  `applyRecovered` uses, so a lease lapsing mid-flush leaves live state and recovered state
  agreeing. A put checks its queue is still the same object, because a queue deleted and redefined
  under the same name during the flush is a different queue and replay would not put the message in
  it.
- **A buffered record is not a durable record, and never was.** Nothing is reported durable before
  the force returns. What a buffered record will not survive is a *process kill*, where the page
  cache used to hold it — so appends that their own caller will not force (a put or acknowledgement
  inside a transaction) are written through, and the policies that never force keep writing through
  as they always did. Under `ALWAYS` no caller is told about a record before it is forced, so there
  is nothing in that window anybody was promised.

Verified with 24 clients putting concurrently against a real broker on a real socket, then
`Stop-Process -Force` and a restart: 4,800 puts confirmed, 4,800 recovered, byte for byte, nothing
lost and nothing invented.

### Taking the thread out of the wait

Group commit made the flush shared, but a producer still had to be *there* to share it: the thread
waited, so the number of writes at the disk was the number of threads. Milestone 17 removed that; see
[Writes that do not wait](#writes-that-do-not-wait). The comparison that matters holds the pool at
four threads and varies how many writes the clients keep in flight:

```
CASE                           PUTS/SEC PER FSYNC   MEAN ms    p99 ms    MAX ms
blocking, 4 threads               1,707      2.4     2.343     7.391   139.688
continuation, 4 in flight           941      2.0     4.225    22.237   128.134
continuation, 64 in flight       29,065     32.0     2.136     3.255     8.749
continuation, 1024 in flight    228,761    487.8     3.906     7.914     8.682
```

Read the second row first, because it is the cost: **at the same concurrency the continuation is
slower**, about half the throughput, because an answer now crosses two thread hand-offs instead of
waiting through one. A second run put the same pair at 2,124 against 1,509. That is the trade, and it
is paid by every deployment whose producers wait for one acknowledgement before sending the next.

What is bought is the rest of the table. The blocking row *cannot* go above four writes at the disk
however many clients arrive; the continuation rows have as many as the clients issue, on the same
four threads. At 1,024 in flight the same pool does 228,761 puts a second — and the figure that says
why is `PER FSYNC`: 487 records sharing one flush, against 2.4. Before this, reaching even 13,000
puts a second took 32 producer *threads*.

The last column is worth noting too: the maximum latency falls, from 140 ms to 8.7 ms. A blocking put
could be unlucky and sit behind a slow flush with a thread doing nothing; a registered one is woken
by whichever force arrives.

Milestones 18 and 20 did the same to the other three writes. An acknowledgement costs a force per message, so a
consumer settling one at a time was bounded exactly as a producer had been:

```
CASE                           ACKS/SEC PER FSYNC   MEAN ms    p99 ms    MAX ms
blocking, 4 threads               1,430      2.3     2.795     7.560   116.589
continuation, 4 in flight         1,911      2.0     2.071     4.026    34.512
continuation, 64 in flight       30,168     32.0     2.064     2.976    34.213
continuation, 1024 in flight    376,077    500.0     2.302     3.534     4.021
```

And a commit, where the force is the whole cost of a transaction:

```
CASE                        COMMITS/SEC PER FSYNC   MEAN ms    p99 ms    MAX ms
blocking, 4 threads               1,714      2.1     2.330    13.312    35.206
continuation, 4 in flight         1,804      1.9     2.184     6.766    99.807
continuation, 64 in flight       32,609     31.3     1.758     2.913     3.119
continuation, 1024 in flight    101,577    250.0     5.139     8.109     9.605
```

And a rollback, which is the one that is not mainly about threads:

```
CASE                     ROLLBACKS/SEC PER FSYNC   MEAN ms    p99 ms    MAX ms
blocking, 4 threads                402      2.1     9.942    27.171    84.014
continuation, 4 in flight        1,798      2.0     2.180     4.366     8.241
continuation, 64 in flight       3,640     31.3    16.867    32.622    32.994
continuation, 1024 in flight    39,815    100.0     9.690    18.458    21.108
```

`PER FSYNC` counts rollbacks here, and each of these rolls back ten acknowledgements, so the top row
is really about twenty-one *records* per force. Read it against what it replaced: each returned
message used to append its redelivery record and force it on the spot, so a transaction of ten cost
eleven serial forces, and both of the first two rows would have sat near 0.09 rollbacks per force.

The throughput column is no use for the batching claim, and a second run says so loudly: it gave
1,446 blocking against 779 at four in flight, where the run above gave 402 against 1,798 — the same
two rows, swapped. At four in flight the blocking and continuation rows are within the noise of each
other and which one wins is a matter of the run, exactly as with the acknowledgement and the commit.
What does not move is `PER FSYNC`: 2.0 against 2.1, and 100 to 200 at a thousand in flight. The
batching is asserted rather than benchmarked — `theReturnsShareOneForce` puts fifty messages through
a rollback and counts **one** force — because a force count is a fact and a throughput figure on this
laptop is a mood.

A consumer's rejection has no table of its own. It is the acknowledgement's mechanism with a
different record in it, and the figure that would be in the table is already asserted:
`aPipelineOfRejectionsSharesItsForces` sends five hundred rejections down one connection to a broker
with one broker thread and fails if they cost more than a hundred and twenty-five forces, where
blocking would cost five hundred. A fourth near-identical table would say less than that sentence.

The commit rows took two attempts to mean anything, and the first attempt is worth recording. Built
the obvious way — open a transaction, put ten messages into it, commit, repeat — the table barely
moved: 937 commits a second blocking against 1,138 at 1,024 in flight, with `PER FSYNC` stuck near
1.0. Nothing was wrong with the commit. The ten puts are made on the issuing thread and dominate it,
so the row was reporting the speed of the benchmark's own loop. The transactions are now built
before the clock starts, and the rows measure the commit.

As ever, these came off one Windows laptop and the throughput columns move by a factor of two
between runs: a second run of the acknowledgement table gave 2,259 blocking against 72,677 at 1,024
in flight, rather than 1,430 against 376,077. The ratio survives, the absolute numbers do not, and
the `PER FSYNC` column is the stable one — because it measures the mechanism rather than the disk.

### What is still slow

The lock is still one lock — it is simply no longer what bounds throughput, since the same code with
no flush runs at 65,000 to 110,000 puts a second through it. Breaking it up is worth doing when
something else makes it the limit, and nothing does yet.

**The write path is no longer what bounds this broker; the wire path is.** All four forcing writes
give their thread back on the native listener, and so do all of the AMQP listener's, so the
remaining limit on a client's throughput is framing, the round trip, and how many commands it is
willing to have outstanding. A client that waits for each acknowledgement before sending the next
gets none of this, by its own choice — see [Known limits](#known-limits).

### What AMQP does per fsync

Milestone 19 did the same to the AMQP listener, and that one cannot be measured the same way. The
core benchmark drives the queue manager directly, so it says nothing about a protocol; and there is
no blocking row to compare against, because the blocking version is gone. What stands in for it is
arithmetic. `AmqpThroughput` runs the broker with **one** AMQP thread and lets Qpid's own client
decide how many transfers to keep in flight:

```
CASE                              SENDS/SEC PER FSYNC   MEAN ms    p99 ms
1 amqp thread, 1 conn sync              741      1.0     1.348     4.449
1 amqp thread, 1 conn async           5,282      7.6     0.188     2.082
1 amqp thread, 8 conns sync           3,559      4.0     2.242     6.638
1 amqp thread, 8 conns async         14,274     16.1     0.545    12.485
4 amqp threads, 8 conns sync          3,048      3.8     2.609    11.459
4 amqp threads, 8 conns async        12,052     17.7     0.653     3.752
```

The third row is the whole claim: **4.0 transfers per `fsync` on one AMQP thread.** A broker whose
transfer path waits for its own force cannot exceed 1.0 there, however many clients connect — one
thread, one write at the disk, one force. It reaches 16.1 when the clients pipeline. The first row
is the floor and is exactly 1.0, which is the sanity check: a client that waits for each disposition
before sending the next gets one record per force no matter what the broker does, and this is the
deployment that pays the hand-off cost and gets nothing for it.

A second run gave 809, 6,186, 3,889, 10,264, 2,719 and 17,488 sends a second, with the per-fsync
column at 1.0, 8.2, 4.0, 12.3, 3.9 and 30.6. The throughput moves by a factor of two, as it does
everywhere in this file; 1.0 and 4.0 do not move, because they are the mechanism rather than the
disk.

Every forcing write on the AMQP listener now gives its thread back. The one that did not until
milestone 21 — a `rejected` or `delivery-failed` disposition, which forces a redelivery record — is
the subject of that milestone; what remains blocking there is the rollback a *teardown* performs, for
a reason given in [Known limits](#known-limits).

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
core like this skips the protocol entirely; most applications want `relaymq-client` instead.

## Building

Needs JDK 21 and Maven 3.9+.

```bash
mvn test        # 2,279 tests
mvn package     # the same, and then the distribution
```

`mvn package` leaves `relaymq-<version>.zip` and `relaymq-<version>.tar.gz` in
`relaymq-dist/target`. `relaymq-dist` holds no code: it is the start scripts, the third-party
licences, and an assembly that puts them beside the jars. The two archives differ only in format;
both carry both sets of scripts, with the line endings each platform needs set by the build rather
than trusted to whoever checked the tree out.

`JAVA_HOME`, `MAVEN_HOME` and `PATH` are set for the current user, so a newly opened terminal has
the toolchain already. `env.sh` does the same for a shell started before that was configured; it is
machine-specific and untracked.

### Continuous integration

Every push to `master` and every pull request is built by `.github/workflows/ci.yml`, on Linux and
on Windows: `mvn clean verify`, and then `.github/scripts/smoke-test.sh` against both archives.

The second step is not a repeat of the first. The tests run the broker's classes; the smoke test
unpacks the archive a customer is handed and starts it with its own scripts, puts three messages,
kills the process without warning, and expects the two nobody acknowledged to be there, in order,
when it comes back. A start script that cannot find its jars, a script that is not executable, a
line ending that is wrong for the platform, and a packaged broker that does not know its own version
are all invisible to `mvn test`, and each one has happened here. It runs anywhere `bash` does:

```bash
.github/scripts/smoke-test.sh relaymq-dist/target/relaymq-*.tar.gz
```

Two platforms because the project is written on one and mostly run on the other. There is no retry
and no quarantine list: a suite that fails on a loaded runner is a
[load problem to be understood](#a-new-suites-fixtures-can-break-a-suite-it-never-touches).

#### What the first runs found

One thing in the broker and the rest in the build and its tests, which is the argument for having
run it.

The packaged broker started and recovered on Linux at the first attempt. The smoke test did not
pass on Windows: the runners' `bash` has no `unzip`, and the script had only ever been run on a
machine that has one. It falls back to the JDK's `jar` now.

Then the release commit — nine version numbers and nothing else — failed on Linux after the same
tests had passed there three times. The build was run eight times side by side to find out why, and
two of the eight failed, in two different suites:

- **Four tests assumed a slow disk.** Each wrote a few hundred records from one thread and required
  fewer forces than records, as evidence of group commit. Where a force takes a millisecond that
  holds easily. Where it returns faster than one pass of the loop, every record finds the committer
  idle and gets a force to itself — 200 for 200, with nothing wrong. `HeldCommitter` now parks the
  committer inside its own callback after the first force, so the rest are waiting together because
  they were made to, and the assertion is exact on any disk: two forces. One of the four had been
  asserting nothing at all; it read the count after the first force and required it to be under
  five hundred.
- **`aPreVoteIsRefusedWhileALeaderIsAlive` gave a follower two seconds to find its leader.** A
  broker that has just lost an election can legitimately take two election timeouts to start
  following the winner, and on a loaded runner that came to 2.9 seconds. The test now waits ten
  election timeouts, which still fails for a broker that never finds its leader.

With both changed the same eight builds all passed, and so did `master` on both platforms; 0.1.0
was tagged on that commit. Eight is a sample and not a proof: enough to say that a failure rate of
one build in four was gone, and not enough to say nothing rarer was left. Something was, and the
very next build found it — the commit after the release, which again changed nothing but version
numbers:

- **A broker was promised a port that the operating system then gave to something else.**
  `aChangeIsWrittenAsTwoRecordsTheFirstJoint` failed with "Address already in use". A cluster test
  has to know every member's port before any member starts, and it found them by binding port 0
  four times, reading the numbers and letting go. Those numbers come from the range the system
  hands out to anyone, and it went on handing them out: each broker already running binds an AMQP
  listener on port 0, and every connection the brokers open to each other takes a local port from
  the same range. The fourth broker, started seconds after the other three, is the one with the
  most time to lose its port. `TestPorts` now gives tests ports from below that range, which
  nothing receives without asking for by number, and `TestPortsTest` checks that claim against the
  range the machine actually reports. That one failure was in twenty-four Linux builds, so no
  number of green runs afterwards will confirm the fix quickly; it rests on the mechanism.

Which broker's bind failed is an inference, and that is its own finding: the annotation said
"Address already in use" and nothing else. It now carries the first six frames that are this
project's own.

None of the three was visible on the machine the suite was written on, and none could be read from
the failed run: a job's log needs a sign-in. So a failed build now puts each failing test, Maven's
own errors when no test failed, or the class that was started and never finished, on the run's
summary page (`.github/scripts/report-failures.sh`).

None of those three is a defect in the broker.

The check on the port range then failed in the first build it ran in, for a reason of its own: Java
reads `/proc/sys/net/ipv4/ip_local_port_range` a byte at a time, because the file claims to be
empty, and the kernel answers the second read with end-of-file. The test saw one number where there
are two. It asks once now, for more than the file holds.

**And then Windows found something in the broker.** `anAmqpConnectionPastTheLimitIsRefused` failed
once: a Qpid client refused for the connection limit was told "an established connection was
aborted by the software in your host machine" instead of the limit. The broker had written its
`close` and closed the socket in the same breath, and the client's next frame turned that into a
reset which discarded the reason. The broker now
[waits for the client's `close`](#closing-with-an-error-so-that-the-error-arrives). The sequence is
reasoned from the symptom and from what each operating system does with a reset, since the run
left nothing else to read; the behaviour it led to is what AMQP asks for either way, and it is
tested directly.

That one is in 0.1.0 as released. It loses no message and admits nobody it should not: a refused
client is still refused, and sometimes, on Windows, is not told why. It is fixed in 0.1.1,
which was cut for it.

Before 0.1.1 was tagged, `master` was built four times on each platform at once. Seven passed. The
eighth, on Linux, failed `aMinorityCannotElect` with the message "broker-3 never caught up with the
leader" above a state dump in which broker-3 was the leader and all three logs were level. The
cluster was healthy and the test was wrong: a second election had moved the lead after the test
first looked, which [this suite learned to allow for](#what-the-flaky-election-suite-turned-out-to-be) everywhere
but in the one wait that insisted the broker it was waiting for could not be leading. Three tests
now wait for one leader with every log level with its own, and take the leader from that answer
instead of from memory. The same eight builds were run again with that changed, and `master`'s own
two beside them: ten passed out of ten, and 0.1.1 is what they built with its version number changed.

The tests of group commit above the core — `PutConcurrencyTest`, `ConsumeConcurrencyTest` and the
AMQP continuation suite — went on asserting "far fewer forces than writes" from one connection
against a real disk, which is the same assumption one layer up. One of them showed it:
`AmqpContinuationTest.manyTransfersAreAtTheDiskAtOnce`, which wrote two hundred transfers and
required fewer than fifty forces, took fifty-four in one of the three full builds of milestone 35,
on Windows, with the broker's code the same in all three.

Six tests in those three suites hold the committer now. The server tests' `HeldCommitter` makes one
write of its own, to a queue of its own, and parks the committer in that write's hand-off, so
nothing is forced while the test sends. The four pipelined tests then require a `Ping` sent behind
their two hundred or five hundred writes to be answered *first* — which is the claim itself, that
the one broker thread got past every write without waiting for any — and all six require exactly
one force once the committer is let go. It was checked in both directions. With every write given
a force of its own, all six fail, with 200, 500 and 10 where 1 was required. With the broker's
thread made to wait for each write, the four pipelined tests fail on the ping. And with the force
replaced by a flush, standing in for a disk quicker than any client, the old assertions failed in
four of the six — 196 forces for 200 transfers — while the new ones pass.

`GroupCommitTest.concurrentProducersShareForces` is the one left, and it cannot be held this way:
its sixteen producers call the blocking `put`, which forces on the caller's own thread and never
asks the committer. It was measured instead. It takes 80 forces for 640 puts on the disk this was
written on, and took 320, 400 and 415 with the force replaced by a flush, against a limit of 480.
So it still passes with no `fsync` behind it at all, but by less than sixteen threads had
suggested. Making it exact needs a way to hold a force that is already in flight, which nothing but
a test would use and the log does not offer.

The build that carried those six tests passed on Linux and failed on Windows, in a test the change
had not touched. `ClusterReseedTest.aReseededReplicaHoldsTheMessages` was part of the way through
filling its leader's log when the leader refused it: "this broker is a follower and cannot deliver
a message; it does not currently know which broker is the leader". The four tests in that class
waited for a leader that was accepting writes, which takes one follower in contact and says nothing
about the other, and three of them then stopped a follower without asking which. Stop the one the
leader was counting on while the third broker is not yet following, and the leader is alone; left
alone for its lease and two election timeouts it stands down, as it should, and refuses whatever it
is asked next. A leader started with only two of the three founders did that 4.8 seconds after its
follower was stopped. That the runner's leader was left alone in that way, and not by a follower
that was following and fell silent under load, is not established: the annotation carries the
refusal and nothing that came before it. What is established is that the tests allowed it. So the
four now wait for a cluster that has settled — every other broker a follower of the leader, in its
epoch, with a log as long as its own — before any of them stops a broker or leans on the leader.

### Releasing

A release is a tag. Pushing `v0.1.0` runs `.github/workflows/release.yml`, which builds that commit,
runs every test, smoke-tests both archives, and publishes them with their SHA-256 checksums and the
version's section of [`CHANGELOG.md`](CHANGELOG.md) as the notes. It refuses, before publishing
anything, if the tag and the poms disagree about the version, if the version is a snapshot, or if
the changelog has nothing under that version's heading.

```bash
mvn versions:set -DnewVersion=0.2.0 -DgenerateBackupPoms=false    # every pom, in one step
# CHANGELOG.md: move what is under [Unreleased] to a heading for the version, with the date
mvn clean verify
.github/scripts/smoke-test.sh relaymq-dist/target/relaymq-0.2.0.tar.gz 0.2.0
git commit -am "..." && git tag -a v0.2.0 -m "RelayMQ 0.2.0"
git push origin master v0.2.0

mvn versions:set -DnewVersion=0.3.0-SNAPSHOT -DgenerateBackupPoms=false    # and commit that too
```

`master` carries a `-SNAPSHOT` version except while a release is being cut, so a broker built from a
development tree does not report itself as a release.

Until 1.0.0 a minor version may change the log format or the wire protocol, and the changelog entry
says when one does. Both are versioned — `LogSegment.FORMAT_VERSION`, `Protocol.VERSION` — and they
are not alike. A change to the log format costs whoever takes the release nothing until they want to
go back: the new release reads the old directory in place, and [Upgrading](#upgrading) is the whole
procedure. A change to the protocol version costs nobody anything for as long as the older version
is still spoken. `Protocol.OLDEST_VERSION` is raised only to be rid of code that is in the way, in a
release that says so, and never past what the previous minor version speaks.

A release that changes the log format has one more step, after it is published and not before:
its archive is used to write the fixtures every later build will read — `ReleasedRecords` for the
records and `ReleasedDirectory` for a data directory, each carrying its command — and they are
committed with the release's name on them. Until then a build that claims to read that format has
nothing to prove it against, and the suites that check the fixtures say so when the format after
that one arrives.

A release that changes the protocol version has the same step for the same reason: `ReleasedFrames`,
run with its jars, writes the frames later builds are held to, under
`relaymq-protocol/src/test/resources/released`. 0.2.0 was one, and version 13 is what its jars wrote.
And every release moves the three lines at the top of
`.github/scripts/interop-test.sh` to itself — version, checksum, protocol — once it is published.

### Benchmarks

Three, all `main` classes in test trees so that `mvn test` compiles them and does not run them. They
are measuring instruments rather than tests: there is nothing to assert, because the answer depends
on the disk.

```bash
# The core write path: producers against the queue manager, no sockets.
java -cp "...:$(cat cp.txt)" com.relaymq.server.bench.Throughput [messages] [bodyBytes]

# End to end: real clients, real sockets, a real broker.
java -cp "...:$(cat cp.txt)" com.relaymq.client.bench.WireThroughput [perClient] [bodyBytes]

# The AMQP listener, driven by Qpid's own client: how many transfers one thread has at the disk.
java -cp "...:$(cat cp.txt)" com.relaymq.server.bench.AmqpThroughput [messages] [bodyBytes]
```

All three print records-per-flush beside throughput, which is the figure to compare across machines: it
describes how well writes are being collected rather than how fast this particular disk is.

## Tests

2,279 tests, with the weight on the failure cases rather than the happy path. Every suite above
`relaymq-core` runs against a real broker on a real socket rather than a stub, because what breaks is
framing, correlation, and what happens when a connection drops — exactly the things a stub would be
written to agree with. Two suites go further and run somebody else's client against the broker; see
[Interoperability is tested, not asserted](#interoperability-is-tested-not-asserted).

### A new suite's fixtures can break a suite it never touches

Milestone 29 added thirty tests and no product bug, and the full suite started failing in two runs
out of three — in `ClusterElectionTest` once and in `ClusterMembershipTest` the next time, neither of
them touched by the milestone, both of them timeouts.

The cause was the fixture. `MetricsEndpointTest` started a broker per test, as a `@BeforeEach`
naturally does: eight brokers, each four thread pools and two bound ports, in a suite that runs in
one JVM. The cluster tests decide elections against a 1.5-second timeout and a joint commit against
six seconds, measured in wall-clock. Nothing was broken; the machine was simply busier, and fixed
timeouts are a measurement of the machine.

Six of those eight tests only read, so they now share one broker, and the two about a broker's
lifecycle keep their own. Three full runs, clean. The number worth remembering is the one before:
two failures in three runs, in code the milestone did not touch, from a `@BeforeEach` that looked
free.

The general version, which this repository has now learned twice: a test suite in one JVM is a
shared resource, and anything measured against a clock is measured against every other test too. The
first instinct on seeing the failures was that they were the flakiness already written up two
sections below. They were not, and treating them as known would have shipped a suite that failed a
third of the time.

### A mutation run that reports nothing survived may have run nothing

Mutation testing here is a script: change one line of the product, run the suites that should care,
record whether anything failed, put the line back. The failure mode of that loop is not a wrong
answer, it is a confident one -- the mutation goes in, Maven exits 0, the line reads `SURVIVED`, and
a gap in the tests gets written down that was never measured. Twice now the tests had not run at all.

Milestone 26 named its suites with `-Dtest=A+B+C`. Surefire separates them with commas; a `+` matches
nothing, and `-Dsurefire.failIfNoSpecifiedTests=false` -- which is there so that naming a class the
module does not have is not a build failure -- turns "nothing matched" into a clean build. Three
mutations were filed as survivors, two of which had been shown by hand, minutes earlier, to fail a
test. The earlier version of the same mistake was running `mvn -o test` without `clean`: Maven prints
`Nothing to compile - all classes are up to date` and runs the previous build, so the suite passes
because the mutation was never in it.

Both are one mistake, which is reading an exit status as "the tests ran and passed" when it equally
means "the tests did not run". So a campaign now reads each log back and aborts outright if
`Tests run:` does not appear in it, and every campaign uses `clean test`. A surviving mutation is a
claim about what the tests do not cover, and it is worth nothing until the run that produced it can
be shown to have happened.

### What the flaky election suite turned out to be

`ClusterElectionTest` failed about one run in twelve for three milestones, a different one of its
tests each time, and each failure was investigated and set aside as "timing". It was timing, but not
the broker's.

Two things were wrong, and both were in the suite. The first: it sampled a leader and then required
that the *same* broker still led seconds later. `awaitLeader()` answers who leads now, and every
helper taking that answer as an argument went on to wait fifteen seconds for that broker to accept a
write, or compared a follower's log against it. A cluster is entitled to elect somebody else a
moment later; when it did, the test waited out its whole deadline on a broker that had stood down two
hundred milliseconds earlier. One of the helpers even said in its own javadoc that a refusal "is not
a failure here" and then asserted on the first answer it got.

The second is what made the first fire: the suite ran with an election timeout of 600ms against a
fetch wait of 150ms. The fetch is the heartbeat, so that is four fetch cycles — and four cycles is
inside what three brokers, three consensus threads and a test client in one JVM lose to a garbage
collection on a loaded laptop. The broker logs from a reproduced failure show it exactly: broker-1
wins epoch 1, and while it is still forcing its `EpochBegin` record, broker-2 — whose contact clock
had lapsed during the leaderless period, when every fetch is refused and every retry re-authenticates
— asks for a pre-vote for epoch 2, gets one from a peer whose clock had lapsed too, wins, and
broker-1 stands down. Nothing there is a fault. It is the algorithm doing what the configuration told
it to.

So the fix is in the suite: every wait re-asks who leads, on every pass, and the put retries against
a freshly resolved leader as its comment always claimed; the election timeout is ten fetch cycles,
the usual ratio, which is also now written down in
[Electing a leader](#electing-a-leader) as a property of a pull-based design rather than a number
somebody chose. One thing did change in the broker: a **granted** pre-vote now says why it was
granted, as a refusal always has. That is worth having for an operator reading a storm of them, and
it is what lets `aPreVoteIsRefusedWhileALeaderIsAlive` establish its premise instead of assuming it —
the test asks until it gets an answer from a voter that was in contact, and tells the two cases apart
by what the answer says about itself.

The honest part: a suite that fails one run in twelve cannot be shown to be fixed by clean runs, and
these numbers do not pretend otherwise. Reproducing it took twelve runs of the class alone, of which
one failed. Base and fixed were then run six times each, simultaneously on the same loaded machine,
and **both** passed six out of six -- so that experiment says nothing, and is recorded because it was
run. What the fix rests on is not the counting: the old helpers held a broker's name and had no way
to ask again, so a leadership change during any of them could only end in a timeout, and the new ones
re-ask on every pass. The counting that is worth anything is the condition the failures actually came
from, a full `mvn test` in one JVM behind three hundred other tests, which has now run clean
repeatedly.

One wart in the four continuation suites, recorded rather than worked around: each drives the apply
by hand through a `Gate`, so a test that fails *before* it opens the gate leaves a record written and
unapplied — and `close`, in the try-with-resources that ends the test, waits for exactly that, for
ever, with interrupts swallowed. The assertion failure is real but it reaches the report as a hung
suite instead of a failed test. Three of the four mutations caught in milestone 20 were caught that
way. It is the same trade `AppliesAreNotStarvedTest` makes on purpose, arrived at by accident.

| Suite | Covers |
|-------|--------|
| `RecordCodecTest` | round-trips, non-ASCII text, bodies past the 64 KiB `writeUTF` ceiling, unknown record types, a delivery claim surviving the encoding, and a put written *before* claims existed and one written before the abandoned count still reading, a record that ends partway through a field refused instead of read as an older one, and every record type refused when it carries a byte more than this build reads — the check that stops an older release reading a newer record short |
| `HeldDeliveryTest` | the core half of waiting for a consumer: a held delivery offered to nobody else and not reclaimed while its hold runs, resumed as the very same message with a fresh lease, still acknowledgeable, refused for anything not in flight, and — the case that carries the design — a hold that runs out taking the ordinary lapsed-lease path, backout count and dead-letter queue included, plus a restart proving it was never durable |
| `ClaimedDeliveryTest` | the producer's half of exactly-once: a resend answered rather than stored, a different tag being a different message, a tag reusable once settled, a claim outliving the message it was made for and pinning its log record until it is given up, a claim on one queue being no answer on another, claims going with a deleted queue or subscription and staying gone, a bounded index that refuses rather than forgets, a transaction's claims committing and rolling back with it, and — the one that carries the feature — all of it surviving `stopAbruptly()` |
| `LogSegmentTest` | framing, torn-tail truncation, zero-filled tails, mid-segment corruption, foreign files, and reading one record back by its offset: the right record returned, an offset that names something else refused rather than decoded, an offset past the end refused |
| `ReplicaReadTest` | what a replica is sent, compared with what was written, from every position in the log and after everything that can move a record or forget one: growth, a roll, a restart, a truncation anywhere, a prune, a reset. Then the same read with the log being truncated and rewritten under it, or pruned; that it holds up no producer, that it returns nothing the disk does not have, and that a damaged record is an error and not the end of the log |
| `MessageSizeLimitTest` | the most a message may come to: the limit and one byte past it, for a body, for properties, for the name an AMQP sender gives a delivery and for the subscriptions a publication is written down for; and what a replica is handed, which has to stop short of the limit and, across segments of a few records each and from every position, never leave one out |
| `LogFormatVersionTest` | two releases over one directory, by opening it as a build that writes format 1 and as one that writes format 2: an older log read in place and its segment left byte for byte as it was, the newer build's first record in a new segment stamped with its own version, an older build refusing the result with a message that names the format and never says "corrupt", the refusal coming before any segment is replayed so that not even a torn tail is trimmed, a newer build that writes nothing leaving the log readable by the older one, an empty older segment having its header replaced — and keeping the sequence it is numbered from — because the next segment would share its name, and a log truncated back into an older segment still not appending to it |
| `ReleasedFormatTest` | what released brokers wrote, read by this build: twenty-two records covering every record type and every property type, and a consensus file holding a vote, an epoch floor and a joint membership, all encoded by the jars in the published 0.1.0 archive. Also the converse — that a build which calls its format 1 writes exactly those bytes — and that every format this build claims to read has a fixture written in it |
| `DurabilityWaitTest` | being told a record is on the disk without waiting for it, and the one comparison that makes it a lie. A force covers what was appended before it began, so releasing the waiter *at* the forced mark rather than below it reports a record that is still in a buffer -- invisible afterwards and unreachable by a crash test, so six threads append while every callback checks the invariant for itself. Plus: an already-forced record settling on the caller's thread with no hand-off, a registered waiter forced for by the committer with no second producer to ride along with, a closed log answering its waiters instead of dropping them, the non-forcing policies registering nothing, and a replica's read not calling a record durable that another thread is still writing, checked against the size of the file |
| `FailedWriteTest`, `LogFailureTest` | a disk that refuses one thing and then works, which is the disk that loses messages: a broker that carried on after it acknowledged ten and kept five. A write refused outright, one that got half way, a force that failed, and each of them under a producer already waiting behind it, a roll, a truncation, a background flush and a policy that never forces. Each time the log takes nothing more, writes out nothing it still held, and a restart finds all that was confirmed and nothing past it. Also the write that is under way on one thread while another forces, running out of memory in the middle of one, and an orderly stop during a background flush, which is not a failure; and that what a restart finds is written again, all of it, before it is forced |
| `PutContinuationTest` | the put that gives its thread back, with the apply driven by hand so the window between "the producer has gone" and "the message is on the queue" can be looked at: the thread returned before the message is deliverable, nothing visible before it is durable, two thousand puts in flight from one thread, a thousand puts costing far fewer than a thousand forces, a delete made to wait for a put it must not overtake, `close` waiting for an unapplied put, a refused apply undone rather than left pinned, and -- the promise itself -- every put answered before a kill still there after it |
| `AckContinuationTest` | the acknowledgement that gives its thread back, which runs the opposite way round from the put: a message must not leave memory *before* its record is down. The apply is driven by hand so the window can be inspected — the thread returned while the message is still held, the answer known before the disk, a lapsed lease refused on the caller's thread for no force at all, a transactional acknowledgement settled at once because its commit owns its durability, an unknown queue thrown rather than failed through the future, five hundred in flight from one thread sharing their forces, a delete made to wait and `close` made to wait, a refused apply undone — and the promise itself, an acknowledgement forced but never applied still honoured after a kill |
| `CommitContinuationTest` | the sharpest line in the broker, crossed by a different thread: a transaction's puts and acknowledgements all take effect at the instant its commit record is durable, and never half of them. Before the apply runs the transaction looks entirely uncommitted on every queue it touched; after it, all of it is there. Plus a commit forced but unapplied replaying in full after a kill, an uncommitted one leaving nothing, a transaction with nothing logged committing on the calling thread with no force, an unknown transaction thrown rather than failed through the future, two hundred commits in flight, and `close` waiting for one that has not applied |
| `NackContinuationTest` | the consumer's rejection, where the ordering is the easiest of the five to get backwards: what it writes is the backout count, so the message must go back on the queue only *after* that record is down -- the message a crash redelivers is, by definition, the one that crashed the consumer. The thread returned while the message is still in flight and still undeliverable, a kill in that window still returning it with the attempt counted, a lapsed lease refused on the caller's thread for no force at all, a non-persistent queue applied inline because it writes nothing, an unknown queue thrown rather than failed through the future, five hundred rejections in flight sharing their forces, `close` waiting for an unapplied one, a lease lapsing inside the window where returning twice would duplicate -- and the branch no other continuation has: a rejection past its limit dead-letters instead, which writes three records under an internal transaction, and the wait is for the commit that closes it, so the move is still visible nowhere or everywhere |
| `ReturnedOnceTest` | one end per delivery, with the first held between the disk and memory while the second is asked for: acknowledged twice in one transaction or once in two, given back by a rejection or a rollback and then settled again in every way, refused as the lease runs out, held or prepared after it was refused, acknowledged or committed as the lease runs out, each leaving one copy or none and a log that opens; an outcome that is in the log when the broker stops leading, and a purge that was waiting when it did; a body that cannot be read holding up no other message; a prune asked for while a message is on its way to the dead letter queue; a late commit that leaves a dead-lettered message its place in the log; and a log in which an earlier release said it twice, opened and replicated |
| `RollbackContinuationTest` | the write whose force was paying for something other than its own record: the abort record needs none, because replay drops an uncommitted transaction at the end of the log, and the force is really for the redelivery records a rollback writes for the messages it hands back. So the assertions are about counting -- fifty returned messages costing **one** force between them where they used to cost fifty-one, serially -- plus the thread returned before the messages come back, puts and returns taking effect together, a transaction that wrote nothing settling inline with no force and no executor, an unknown transaction thrown rather than failed through the future, the records down before the apply so a kill still returns them with their counts advanced, the blocking path forcing before it returns, `close` waiting for an unapplied rollback, and the race the wider window created: a lease lapsing between the decision and the apply, where requeueing twice would put one message on a queue twice |
| `SweepBatchingTest` | the housekeeping tick, where the assertions are force counts because there is nothing else to measure: expiries and lapsed leases on one queue sharing a force, ten queues sharing a force, a sweep that found nothing forcing nothing, the sweep `get` does costing one force rather than two, a non-persistent queue writing nothing at all, a sweep whose returns dead-letter still batching, and the two that are not about batching -- the abandonment counts down before the messages come back, so a kill in the window cannot lose them, and an expired message's pin released with it, without which a queue of short-lived messages grows a log it can never prune while reporting a depth of zero |
| `SuspendedLinkSweepTest` | one line of scheduling, and the reason the broker's clock was threaded through the link registry: that the housekeeping tick really does give up the holds that have run out. It asserts the registry's record going away rather than the messages coming back, because the messages come back either way -- a held delivery's lease carries the same deadline, so the core's own sweep returns them in the same tick. The record is the part only this clears, and leaving it means a link reattaching later is told it can resume a delivery somebody else now has |
| `AbandonBatchingTest` | the other end of the same path: everything a departing consumer was holding, handed back together. Fifty deliveries for one force and fifty across ten queues for one force, because one client consumes from whatever queues it likes; the abandonment counts on the disk before the messages are visible again, so a kill cannot hand back work with the attempt uncounted; an abandonment counted as an abandonment and not a backout, however many arrive at once; a non-persistent queue writing nothing; an empty batch asking the log for nothing and -- the one deliberate hole in this class's deny-by-default manners -- not being refused by a follower either, because a client disconnecting from a replica holds nothing and must not raise on its way out. Then the two that make it a batch rather than a loop: a delivery whose queue was deleted, and a lease that lapsed first, each skipped rather than costing the other forty-nine |
| `AmqpLoginTest` | a peer that skips the login, repeats it, or writes two hundred of them at once: one password checked, no session, no place in the connection count, and nothing learned about which queues exist |
| `AmqpContinuationTest` | the AMQP writes that give their thread back, which no client can observe: a connection driven frame by frame with its continuations held in a queue, so the window between "the transfer was taken" and "the disposition was written" can be looked at. A transfer accepted only once it is durable, and two hundred of them at the disk at once behind a held committer and then covered by exactly one force; a refused transfer rejected on the spot with no wait at all; a discharge accepted only once the commit record is down; a disposition confirmed only once the acknowledgement is, and a ten-delivery range answered with one frame and forced once rather than ten times; a release and a transactional settlement answered inline because neither forces anything of its own; a sender giving up its delivery tag *inside* the window and not being left holding a claim; accepted transfers surviving a kill; a disconnect in the window neither undoing the write nor writing to a connection that has gone — and, checked after every test, that every frame was written by the connection's own thread |
| `AppliesAreNotStarvedTest` | the deadlock that sat in this broker for two milestones: a purge, a delete and a close each wait for every record to be applied, by blocking the thread they are on, so an apply scheduled onto that same pool waits for the thread that waits for it. Each test pipelines the wholesale operation immediately behind a write, on a broker with **one** broker thread — behind a put, a delete behind a put, behind an acknowledgement, behind a commit, a shutdown behind fifty puts, and a purge behind two hundred AMQP transfers, which is the one that says the two listeners must not share a pool. They are written to fail by hanging, because a wait that swallows interrupts cannot be broken by `@Timeout` |
| `ConsumeConcurrencyTest` | the consuming half of `PutConcurrencyTest`, over a socket against a broker with **one** broker thread: five hundred pipelined acknowledgements, five hundred rejections and two hundred commits, each batch sent while the committer is held, so that a ping behind it has to be answered before any of it and the whole of it is then one force, exactly — work answered from behind a batch, and the two windows that decide where a session's bookkeeping happens: a `Release` pipelined behind an acknowledgement refused rather than allowed to undo it, and a `Put` pipelined behind a commit refused rather than allowed to join it |
| `PagedBodyTest` | that the log really is the message store: an enqueued persistent message holding no body, two hundred 64 KiB messages draining correctly against a 1 MiB cache, bodies found in a segment that is no longer the active one, a restart loading none of them, the ordinary drain-at-once case never reading the disk at all, a byte flipped mid-segment under a running broker reported rather than delivered, a dead-lettered message keeping its body and being repointed at its *new* record so the old segment can go, a transactional put paged the same way, a non-persistent queue keeping its own bodies, and a waiting body pinning its segment against a prune |
| `BodyCacheTest` | the accelerator on its own, where every case is a way of losing track of bytes: the budget held under load, eviction in access order, a body too large to admit refused rather than evicting everything, replacing a body not counting it twice, forgetting releasing exactly what it held, a zero budget holding nothing, and a negative one refused |
| `QueueManagerTest` | put/get/acknowledge, priority and FIFO ordering, transaction visibility, expiry |
| `RecoveryTest` | every test kills the broker with `stopAbruptly()` — no clean shutdown, nothing forced on the way out, and a visibility timeout too short for the log to hold |
| `DataDirectoryLockTest` | one broker to a directory: a second refused with nothing in the directory changed, by either name for it, from a process of its own and from a second application in one container; a killed broker being no obstacle, nor one nobody closed whose directory is gone; the lock let go of by every way of stopping and every start that fails; no lock file added to a directory refused for a newer format; a file system without locks, a broker with no right to list what is above its directory, and an interrupted thread |
| `LongTimeToLiveTest` | a time to live or a visibility timeout too long to count, on the leader, on a replica promoted after it, and after a restart |
| `PreparedTwiceAtOnceTest` | one branch name asked for by a second transaction while the first is held at the disk with it, the refusal naming the transaction that has it, and the name given back when the disk refuses |
| `TwoPhaseCommitTest` | the promise, and everything that must stop happening once it is made: a prepared transaction's puts still invisible, its acknowledged message surviving five lease sweeps and a poison limit of one, the branch still in doubt after a `kill -9` while the *open* transaction beside it is discarded, commit and rollback both working after a restart, either resolution surviving the restart after that, a prune on both sides of a restart that must not take away the record the commit needs, a purged branch's records held in the log by nothing but the pin recovery installed for them, a prepared message's id not being handed out twice, a branch forgotten once resolved so a second answer is refused, `rollback(txnId)` refused for a prepared transaction — which is what a disconnect would have done — one branch refused for two transactions, preparing twice writing nothing, and a promoted replica inheriting the doubt |
| `XidTest` | the branch identifier as a map key, a log field and something an operator types: value equality on all three fields, arrays copied in and out so nobody can rename a prepared branch after the fact, the canonical form round-tripping including an empty branch qualifier and a negative format id, and every malformed text refused with the form quoted back |
| `LogPruningTest` | the only operation that destroys log records: every test prunes, kills the broker, reopens, and checks what comes back — a live message in the middle of the log, a dead letter target whose define record was dropped, a backout count, an open transaction pinning the log, the numbers of a transaction and a message nothing is left of, a prefix-truncated log still readable |
| `QueueAdministrationTest` | purge and delete across a kill, in-flight messages, a purge that must not reach forwards, delete refused while a transaction that has used the queue is unresolved and by nobody else's, a subscription's queue that goes only with its subscription and is nobody's dead letter queue, a reused queue name honouring its *second* definition, and an empty queue reporting no outstanding work however the messages left it |
| `GroupCommitTest` | the write path with several producers on it, which is the one place the lock is let go mid-operation: that forces really are shared rather than one per record, that every put which returned survives a kill, that priority order is indifferent to the order applies land in, and that a purge, a delete or a commit racing concurrent puts leaves memory and replay describing the same queue |
| `RedeliveryTest` | lapsed leases, acknowledgement after a lapse, poison messages, dead-letter atomicity across a crash, arrival counts that a redelivery must not inflate, and the two counts kept apart: twenty lapses not reaching a redelivery limit of two, either limit dead-lettering, and both surviving a restart along with the limit they are measured against |
| `RequeueTest` (core) | dead letters going back: each to its own queue or all to one, the same message with nothing held against it, one that fails again not taking the turn of another, a log cut at every byte of a move leaving it on exactly one queue, and every reason to stay — with a consumer, no source, no such queue, not allowed, full, no room on the disk — counted and moved nowhere |
| `DeadLetterKeptTest` | a dead letter queue losing nothing: a message that arrived at its limit outliving hundreds of looks nobody answered for, a defined one counting from the arrival, both after a restart and from an older log, and no client able to say how often its message has failed |
| `FrameCodecTest` | every command and response round-tripped, truncated frames, declared lengths that exceed the frame, one property of every type surviving the wire, an unknown property type code answered as a protocol error rather than an exception, and a get frame from a client older than selectors reading as no selector |
| `ReleasedFramesTest` | 97 frames the published 0.1.0 jars encoded, read by this build and written by it again byte for byte at version 12 |
| `VersionedFramesTest` | what version 13 changed and nothing else: the frames that differ, each new field where it belongs, an old peer's silence read as format 1, a whole epoch discarded only where that can be said, and bytes left over refused from 13 on |
| `PropertyTypeTest` | the eight type codes pinned as format — several of these types are the same width, so a renumbering would read old logs as the wrong type in silence — plus that nothing is exact without being numeric, and that a string is not numeric however numeric it looks |
| `PropertyValueTest` | that an `int` and a `long` holding the same number are not the same property, which is the distinction a text store cannot make; locale-independent rendering checked under a comma-decimal locale; and that `ofText` reads every value as the string it is rather than the number it looks like |
| `SelectorTest` | the selector language, in eight nested groups: the specification's worked example both ways round, unlike-type comparison being *false* while an absent property is *unknown*, every row of the three-valued truth tables reached through `NOT` because that is the only way to tell unknown from false, `LIKE` patterns whose ordinary characters must stay literal, exact against approximate division, and thirty-odd selectors that are refused — each naming the character it stopped at |
| `SelectorDeliveryTest` | delivering under a selector: the matching message taken and the rest left ready, a passed-over message still a *first* attempt with no counts advanced, ordering among matches holding against an interleaved priority/arrival set, an expired message swept before any selector sees it, the broker's own header fields selectable, the scan counter, and the one that closes the loop — two messages carrying `"2"` and `2`, answering `n > 1` differently after a restart |
| `SelectorCacheTest` | that the same text compiles once, that the bound binds, that the least recently used entry is the one dropped, and that a parse failure is refused without being remembered — because its keys are text a client chose |
| `SelectorIntegrationTest` | selectors over a real socket: a malformed one answered with `INVALID_SELECTOR` without taking the connection down, a parked consumer not woken by a message it does not want, and the case only a parked consumer shows — a consumer asking for `region = 'MARS'` parked ahead of one asking for `region = 'EU'`, which must not starve it |
| `TopicFilterTest` | the topic tree with no broker at all: `+` consuming exactly one level and not zero or two, `#` consuming the rest *and* matching its own subtree root, a filter longer than the address it is tested against, and the refusals — a wildcard in a published address, `#` anywhere but last, a wildcard character buried inside a level name (`c++`), an empty level, a trailing separator, and the depth and length ceilings. Levels are split by hand rather than by `String.split`, which drops trailing empties and would read `orders/` as `orders`: a trailing separator is a typo worth reporting, not one worth guessing at |
| `TopicDeliveryTest` | fan-out in the core, which is where every claim the design makes has to hold: one publication arriving on three subscriptions with three independent ids and three independent acknowledgements, a publication no subscription matches writing **no bytes**, the three bodies coming from one record, a selector applied at fan-out so the passed-over subscription never scans anything (`selectorScans` at zero), typed properties surviving the copy, `RELAYMQ_Topic` naming the concrete address under a wildcard subscription, a durable subscription accumulating across *two* restarts while nobody listens, a non-durable one not surviving one, a mixed fan-out writing a record that names only the durable half, unsubscribe and resubscribe, a conflicting resubscribe refused, a wildcard publication refused, the reserved queue prefix refused to `defineQueue`, priority and expiry holding per copy, and a message with no id yet reporting `JMSMessageID` as absent rather than as `ID:0` |
| `TopicIntegrationTest` | the same over a real socket: subscribe then get, two subscriptions acknowledged separately, a publication to nobody answered `delivered: 0`, `INVALID_TOPIC` for a wildcard publication with the connection still usable afterwards, a malformed filter and a malformed selector each refused at subscribe rather than at delivery, an idempotent resubscribe and a conflicting one, unsubscribing twice, a selector filtering at fan-out, the reserved prefix refused over the wire, a delivered message naming its topic — and the one only a socket shows: a consumer parked on an empty subscription queue woken by a publication to the topic |
| `JmsTopicTest` | the JMS mapping, which is where subscriptions get complicated: publish and subscribe, fan-out to two subscribers, nothing kept for a subscriber that arrives later, the destination being the topic rather than the backing queue, durable accumulation across two connections, a non-durable subscription ending with its consumer, the client-id requirement and client-id scoping, a second consumer on an unshared subscription refused, a shared durable subscription splitting its messages, `createDurableSubscriber` and `createDurableConsumer` reaching the same subscription, `unsubscribe` refused with a consumer attached, `noLocal` refused, a subscriber name containing `|` refused, the pre-2.0 topic interfaces, a transactional publish invisible until commit and a rolled-back one reaching nobody, an unshared and a shared durable subscription of the same name staying two subscriptions because the kind is part of the composed name — and the bug that was found by writing it: an asynchronous `MessageListener` created with a selector being handed every message, because the listener's poll loop was the one get path that did not pass the selector |
| `JmsPropertyTypeTest` | the specification's property conversion table, with no broker: an `int` that reads as an `int`, a `long`, a `float`, a `double` and a `String` but not as a `short` or a `boolean`, a `long` that cannot be read as an `int`, and a string that still parses into any numeric type it fits — the direction that kept working |
| `CommandHandlerTest` | one command at a time, with no Netty in the way -- including what each way of returning a message costs it (a nack a backout, a release neither count) and who may say it: every settlement refused from a session that was handed the message by nobody, refused again once the lease has lapsed, and refused identically whether the message is held elsewhere or never existed |
| `LauncherTest` | the two command-line flags that take a number with a unit attached, because a flag read wrongly misconfigures a broker in production rather than failing in a build: megabytes read as megabytes and not overflowing, `--body-cache 0` accepted — the setting that proves the cache is not load-bearing — where `--prune-period 0` is refused in favour of spelling `off`, and every refusal quoting back what was typed. And that a broker whose log has failed stops, from a thread that holds none of the locks the shutdown needs. And that a second broker on a data directory, in a process of its own, says so in a sentence and exits with status 2 |
| `PutConcurrencyTest` | the same thing over a socket against a broker with **one** broker thread: five hundred pipelined puts all at the disk at once -- sent while the committer is held, with a ping behind them that must be answered first and exactly one force for the lot afterwards, because a blocking put on one thread could have one at the disk at a time and neither the clock nor a ratio of forces is a fair witness on a fast disk -- a ping and a queue-stats answered from behind two hundred puts, eight connections sharing the one thread, refusals still refused, and every acknowledged put still on the disk after a kill |
| `SessionTest` | what one connection remembers it is holding, tested directly because the broker-wide message id counter means no sequence of commands can present a session with the same id on two queues — plus eight threads using one session at once, and a transaction resolved on one thread while another works, which is the pair that fails every run against the unlocked version this class used to be |
| `HandshakeTest` | what a connection settles first: the newest version in common for eight pairs of ranges, a refusal that names both, two hundred guesses in one write tried once, nothing behind a refusal carried out, the reason still readable by a client that goes on sending, a refused client that stays hung up on after five seconds in the clear and over TLS, what it had leased given back at once and not then, and a client that reads no answers not read from, and owed every one of them when it does |
| `ConnectionCodecTest` | the version changing between two frames of one read, only the first handshake settling it, answers written in the version agreed byte for byte, and an answer too large to send replaced by one that says so. Also what one connection may have waiting before a login and after it, nothing kept behind a frame that was refused, and a connection that says nothing closed |
| `LogFormatInterlockTest` | a leader of a later log format, which is this build with another number, and replicas that cannot read it: sent nothing, counted for nothing, keeping what they have, warned about once, and catching up once upgraded. And replication between versions 12 and 13 in both directions |
| `LargeMessageTest` | the largest message accepted delivered and replicated, one byte more refused, a follower behind by twenty mebibytes catching up without an answer that could not be sent, and the core's two limits held to the protocol's |
| `FollowerTest` | a real follower whose peer is a script, for what no broker of this tree will do: lead an epoch that is over, be in one nobody voted for, ask for a vote in the middle of a pre-vote, answer nothing, or something unreadable, or in a version not offered, or as 0.1.x does. A vote decided on the log as it is once the epoch has moved, a vote for a broker that is then gone, a promotion that takes no epoch it was told is taken, a whole epoch discarded in one step when the leader says so, and silence once its own disk has refused a write |
| `LostLeadershipTest` | a write waiting for its replicas when its broker is told of a later epoch, or stands down for want of followers: refused then, and not acknowledged by whatever leadership comes after. And one waiting while a broker comes back with a longer log than its leader's, which must not count |
| `ServerIntegrationTest` | real sockets: ordering per connection, malformed frames, what a disconnect releases |
| `StoppedListenerTest` | a listener that is stopped while its queue manager goes on: what its clients held, on either port, is back before `close` returns |
| `LongPollTest` | parked requests: delivery on arrival, timeout, disconnect, two consumers on one queue, no leaked waiters |
| `RelayMqClientTest` | pipelining, correlation, timeouts, statistics |
| `ClientVersionTest` | a client and brokers of other releases: followed through an upgrade and a rollback, refused at first and then not trying again, refused while reconnecting and saying why once in the log and to every caller, a broker that lets it in and leaves, and a handshake nobody answers leaving no socket behind |
| `UpgradeFromReleaseTest` | the upgrade itself: this build started on a data directory the 0.1.0 broker wrote and was killed over. Five queues and not the deleted sixth, the purged one empty, the in-flight message back at the front and not counted as redelivered, typed properties found by a selector, an expiry a century out, a 100 KiB body read from the old segment, two prepared transactions still in doubt and then resolved one each way, two subscriptions with their backlogs and still filtering new publications, a dead-lettered message and the rule that sends the next one after it, and a second restart over the release's records and this build's as one log |
| `ClientTransactionTest` | isolation between clients, rollback on an unresolved close |
| `ClientReconnectionTest` | a broker killed mid-flight: session epoch, refused stale work, held messages returned |
| `ReconnectPolicyTest` | backoff arithmetic, including the bounds |
| `JmsMessagingTest` | round trips, the headers the provider owns, read-only received messages, the durability refusal, foreign messages, every refusal carrying a reason |
| `JmsAcknowledgementTest` | *when* the acknowledgement actually reaches the broker, in each mode — the tests most likely to catch a provider that looks right — and what closing gives back: a held message released at once and unblamed, four restarts around a limit of one not dead-lettering anything, and a listener's failure left to its lease. Plus one message too late among several, which does not keep the others from being acknowledged |
| `JmsListenerTest` | asynchronous delivery, a listener that throws, `start()`/`stop()` gating, closing a blocked receive |
| `CredentialsTest` | credentials on the wire, an unknown mechanism, an absurd declared length — and that a password is never printed by a command's `toString` |
| `PasswordHashTest` | salting, the stored cost being honoured after the default changes, a lowered cost refused, every shape of malformed entry failing closed |
| `AccessPolicyTest` | deny by default, prefix bounds (`SHIP.*` must not reach `SHIPPING`), ambiguous patterns refused, the reserved system principal, and every topic a filter takes in, its root included |
| `PasswordFileAuthenticatorTest` | an unknown user and a wrong password refused in identical words, reserved names, duplicate users, all-or-nothing reload, and who is still who they were after one |
| `SecurityIntegrationTest` | authentication and authorization through a socket: the connection dropped after a refusal, `NOT_AUTHORIZED` before `UNKNOWN_QUEUE`, filtered listing, the dead-letter injection path, a transaction not widening permissions, a subscription authorized against its **topic filter** rather than against the `RelayMQ.SUB.*` queue it is stored in — and the other half of that, a principal who may not consume the topic refused when it names the backing queue directly, so the indirection is not a back door — and every command that bypasses `handle` — a put, an acknowledgement, a commit — refused before `Connect` just as the ones that go through it are |
| `TlsRefusalTest` | TLS files that are there and cannot be used, one mistake to a test: a wrong password, a forgotten one, one too many, a cipher the JDK does not have, a key in the older form, a damaged one, a chain out of order, a file with no key or no certificate in it, and a key that belongs to another certificate, each refused in a sentence that names the file and never the password |
| `ServedTlsTest` | when a certificate replaced on disk is taken up: after two looks that agree, not while somebody is writing, not without its key, not once expired or before its time; what is said about one that cannot be used or is near its end, and how often; a list of client authorities replaced under a certificate that has expired |
| `RenewedCertificateTest` | the certificate each of the three ports presents before and after a renewal, a connection that was open throughout, and what `reload-security` answers and audits when the new files are good and when they are not |
| `TlsConnectionTest` | real certificates: a wrong authority refused, a hostname the certificate does not cover refused, plaintext refused by a TLS listener, mutual TLS, re-authentication on reconnect |
| `JmsSecurityTest` | `createConnection(user, password)` end to end, `JMSSecurityException` for both kinds of refusal, a session surviving a refusal |
| `RequeueRightsTest` | who may send dead letters back and where to: `put` asked of each queue they came from, `consume` for a queue the caller chose, a source a client made up being worth nothing, and a consumer that was waiting given what arrives |
| `ControlPlaneTest` | who may send an administrative command: a consumer that cannot purge, `admin:*` that does not grant `$broker`, a queue that cannot be named `$broker`, a refused purge changing nothing, a policy reload taking effect on a live session, a claimed delivery showing up in the broker's own statistics, because a claim that pins the log and cannot be seen is a support call, and the body cache reported with a put-then-get costing no disk read at all |
| `PreparedTransactionTest` | two-phase commit as a client sees it, where the session is the part that only exists at this layer: a prepared transaction surviving `onDisconnect` while an open one beside it is rolled back, its reserved message not handed back by that disconnect, its old transaction id naming nothing afterwards, an application with `put` on one queue and no broker rights still able to prepare and commit its own branch, the same application refused on somebody else's branch and on the list, an operator resolving what it left behind, a branch identifier used again by somebody else, which is theirs to decide, and a 64-byte branch qualifier arriving unmangled |
| `AdminCliTest` | the tool in process against a real broker: exit status telling a refusal from a usage error, `--json` staying parseable when a queue name contains a quote, `get` returning the message unless told otherwise -- and costing it nothing to do so, six looks at a message whose limit is two with the dead letter queue still empty afterwards -- a prune that removed nothing explaining why, `info` showing the body cache and its hit rate, and a requeue saying what stayed and why |
| `FailoverTest` | a client given every broker of a cluster, with real pairs and scripted ones: the leader found among followers, moved to when the old one closes, refuses, goes silent or stands down under a consumer that waits, late answers belonging to the session they were asked in, nothing sent twice, and a client with one address left as it was |
| `SilenceWatchTest` | when a broker counts as silent, on a clock the test moves: not while anything is read, nor while a large message is still being written, nor because the process was suspended |
| `ReplicationTest` | the core's half of replication without a socket: an epoch adopted from the first batch, a stale epoch refused, a diverged log truncated and rebuilt by replay, divergence below the oldest surviving record reported as unrepairable, only the epoch nobody else saw discarded, two leaders of one epoch told apart, exactly the shared records kept through random histories of two brokers, a follower refusing every client operation, a sender's claims left to the leader so that what a follower holds is only ever what it was sent, and a batch holding a record from a newer release refused whole — not even the records before it written — as a matter of release and not of damage |
| `ReplicationIntegrationTest` | a real leader and a real follower over real sockets: a queue definition learned from the log, a follower that refuses clients but answers statistics, `replicate` not implied by `admin`, writes refused with no replica in contact, a promotion refused while behind and allowed with force, a replica below the pruned base told where to start again rather than refused, a parked fetch woken by a write, a write concern satisfied on a broker with **one** broker thread, and a commit held open until a replica has it — distinguished from an outright refusal by which of the two messages comes back, so the test cannot pass by the write never happening |
| `ReplicatedAnswersTest` | what a client hears while the one replica, played by the test, has not fetched: a send, a publication and a commit through Qpid, the three commands of a two-phase commit, a branch committed over HTTP and the list of those in doubt, each held until it does; what each is told when it does not; a claim on a branch lasting until the answer; a step-down with a commit waiting; and a cluster of one that is given a second broker |
| `AmqpWriteConcernTest` | the same frame by frame, with the ten seconds over when the test says so: resends, the unsettled map, transactions, detaches, closes of every kind and dropped connections in the middle of the wait, and the credit held back |
| `NewLeaderTest` | that a leader waits for a majority from the first record of its leadership, promoted or elected |
| `WriteConcernTest` | that a later leadership does not vouch for an earlier one's write, and that a broker with no replicas is asked for nothing |
| `ClusterElectionTest` | three real brokers electing their own leader: a leader chosen from a cold start, the old leader's records surviving the election, a candidate with a short log refused the vote, one vote per epoch honoured across a restart, a cluster of three surviving one loss and refusing writes after two, a follower naming the leader in its refusal, and a broker closing cleanly while its consensus thread is mid-fetch. Also a follower made to believe a dead broker leads it -- by a real vote, the only way in from outside, since granting one counts as contact with the candidate -- after which one of the two that are left must be leading and the other following it. Every wait in it re-asks who leads instead of being handed an answer, which is what it got wrong for three milestones: see [What the flaky election suite turned out to be](#what-the-flaky-election-suite-turned-out-to-be) |
| `PrometheusExporterTest` | the scrape read as a string, with no socket: every sample line matched against the format’s grammar, HELP and TYPE declared once per family rather than once per sample, counters named `_total` and gauges not, and the two mistakes that are silently fatal — histogram buckets emitted non-cumulatively, which makes every quantile wrong while nothing complains, and a decimal comma, which makes the metric vanish on exactly the hosts nobody tested on. Plus a queue name that would otherwise close its own label, and replica lag floored at zero for a replica ahead of its leader |
| `AmqpInteropTest` (selectors) | somebody else's client sending a selector as an AMQP filter: qpid-jms refuses the attach unless the broker echoes the filter it asked for, so reaching the assertion at all proves the handshake was honest, and the message being the right one proves the filter was obeyed. Plus an int sent by an AMQP sender compared as a number, which had nothing to work with before the property types went into the format |
| `MetricsEndpointTest` | the part only a socket shows: the content type a scraper checks before parsing, `/healthz`, an unknown path refused without leaking metrics, every write method refused because no route here changes anything, `HEAD` with no body, the port gone when the broker stops, and no listener at all unless one was asked for |
| `ForceStatsTest` | the count, the buckets and the total agreeing with each other; the average landing inside the buckets that were filled, which is the weakest assertion that still catches timing and bucketing measuring different things; housekeeping forces deliberately uncounted; the snapshot being a copy, since an exporter holds one every scrape; and the interval flusher counting its forces, which it did not before this milestone |
| `ReseedTest` | reseeding at the level it is decided: a replica pruned past catching itself up, and holding the **bodies** afterwards rather than only the sequence numbers; a reseed discarding a history of its own and renumbering; the epoch floor surviving a restart, which is why it is written before the deletion and not after; a superseded leadership refused the one instruction that destroys a log; an epoch floor of zero and one from the future both refused; the membership re-stated by a prune and kept across a reseed; and the three cases of agreement at a log’s own base — vacuously agreed for a replica claiming nothing below it, refused for one that claims an epoch there, and still refused one record lower |
| `ClusterReseedTest` | the same thing on sockets, which is where the loop was found: a replica killed, pruned past while it is down and rejoining by itself; a reseeded replica holding the message written after the prune; a broker joining a cluster that has already pruned, which `add-broker` used to refuse by design; and a broker started as a **joiner** learning the membership, so the only way it can hold one at the end is to have been told |
| `MembershipTest` | the arithmetic a membership change rests on, which is almost entirely one method: a set of brokers that is a majority of one list and not the other must decide **nothing**. The two disjoint majorities a single-step change would allow are written out as the arithmetic rather than as prose -- `{a,b}` carries under three and `{c,d,e}` under five, and under the joint configuration neither does -- plus a departing broker keeping its vote until the change commits, votes from brokers that are not members ignored rather than counted, and four being a poor cluster size |
| `ClusterMembershipTest` | four brokers' worth of ports, three started, so there is always one to add. A fourth joining a cluster that is already serving; a broker nobody has heard from refused rather than made a voter every write waits for; a follower removed and no longer counted; a leader removing itself, carrying the change out and *then* standing down; the last broker refused because removing it is a shutdown; a joining broker refusing a vote because it does not yet know what a majority is -- and the two that say it is really joint consensus: the change read back **out of the log** as two records with the first naming both lists, because a safe change and an unsafe one look identical in a run where nothing fails; and a cluster grown from three to four then cut to two, where a write must be refused although the number it was configured with is still satisfied |
| `BelievedLeaderTest` | what a follower concludes from a refused fetch, as a function so the fetch loop need not be stopped to be asked: a refusal naming somebody else is believed, one naming nobody clears the belief, and one naming the refusing broker itself clears it too -- that last being a real state, not a malformed message, and the one that otherwise loops for ever |
| `AmqpCodecTest` | the AMQP type system, weighted towards *reading* encodings this codec does not write: every legal form of the same value, a compound whose size width comes from its constructor and not its value, arrays sharing one element constructor, a described array's descriptor written once, declared lengths bounds-checked before anything is allocated, and that a symbol array is written as an **array** and never a list |
| `PerformativeCodecTest` | all nine performatives: a short field list being legal (absent is not zero), a long one ignored rather than refused, a `flow` distinguishing absent credit from no credit, capabilities in every shape a peer sends, a wrongly typed field refused *by position*, and a coordinator read and written back as a coordinator rather than as a target wearing a label — asserted on the bytes, because this codec would read its own mistake back perfectly |
| `AmqpFramingTest` | the frame header, including an extended header actually sent — `DOFF` is a word count, and a decoder that assumes the body starts at byte 8 passes every other test; heartbeats, a frame smaller than its own header, the three protocol headers, and that a SASL init never prints its password |
| `AmqpMessageTest` | the message sections: order, unknown sections from a newer peer skipped, several data sections joined, an `amqp-value` body, header defaults, and an application property keeping the exact type it was sent as |
| `TransactionsTest` | the transaction types on their own: a `declare` and a `discharge` read out of a message body, a discharge defaulting to *commit* and one naming no transaction refused, a body that is neither refused with its descriptor named, a `declared` outcome checked at the constructor byte, a transactional state with and without an inner outcome, and an outcome reading the same whether or not a transaction wrapped it |
| `DeliveryStateTest` | the four outcomes mapped onto broker actions, that `released` does not advance the backout count, and that an unrecognised state is read as `released` and never `accepted` |
| `AmqpMessageMappingTest` | both halves of the storage bargain: a plain message projected so a native consumer reads it as text, every scalar property type surviving storage, and a footer, an `amqp-sequence`, a map-valued property or a property named like one of the broker's own fields sending the whole message down the byte-for-byte path instead |
| `AmqpInteropTest` | **Apache Qpid's JMS client against this broker, over a socket.** A send stored and readable natively; a native put received as AMQP; a round trip with typed properties, priority and delivery mode; a 400 kB message fragmented across frames and reassembled; credit holding a queue back; an unsettled delivery returned when its connection dies; a `MapMessage` carried through the byte-for-byte path; two sessions not seeing each other's deliveries; fifty sends still on disk after `stopAbruptly()`; and **eight transaction tests** — sends invisible until the commit, a rollback leaving nothing, uncommitted work dying with the connection, a transacted consume committing and rolling back, a consume and a send committing as one, a commit surviving `stopAbruptly()` while an open transaction does not, and two sessions' transactions staying apart |
| `AmqpTransactionTest` | the transaction paths a well-behaved client never reaches, driven frame by frame: a transfer and a disposition naming a transaction nobody declared, a discharge arriving twice, a `declare` carrying a `global-id`, a coordinator put where a source belongs, a pre-settled coordinator message, nonsense sent to a coordinator, a transactional *rejection* applied at once rather than held, and a rollback on each of detach, end, close and a dropped socket |
| `AmqpInteropTest` (topics) | somebody else's client doing pub/sub: a topic recognised by its `topic` capability rather than by its name, fan-out to two AMQP subscribers, a durable subscription that Qpid re-attaches to with no source address and finds again, `unsubscribe` arriving as an attach with no source at all followed by a closing detach, a non-durable subscription deleted when its receiver detaches, a wildcard producer refused at the *attach* — which is where Qpid surfaces it, from `createProducer` — a subscription selector sent as an AMQP filter and applied at fan-out, and a subscriber that only waits told when another broker leads, while a client that has yet to ask for anything is left alone |
| `AmqpLinkRecoveryTest` | link recovery in the **producing** direction, driven frame by frame because no JMS client can reach it: the default mode settling on the spot and claiming nothing, `second` holding the delivery open, a reattached link being told what arrived, a resend not stored twice, a resend with no body at all still resolved, a closing detach forgetting the claims where a dropped connection keeps them, `durable: 2` answered rather than refused on a source and honoured on a target, a filter this broker does not apply dropped from the attach echo rather than claimed, claims kept apart by link and by container and untouched by a consumer's link of the same name, the claim surviving the broker restarting, and a broker that has stopped leading writing nothing and sending the client elsewhere, whether it settles, closes, reattaches or resends. Plus the three frames that make up AMQP's **unsubscribe**, which no JMS client can be made to send out of order: an attach with no source element at all answered with the node the broker holds rather than with a null terminus — which would read as a refusal and leave the client waiting for the detach a refusal must carry — then a detach that does *not* close leaving the subscription alone, and one that does taking it away |
| `ClaimGivenUpEarlyTest` | a claim given up before there is one to give up, each asked of the running broker and again after a kill: settled or closed while the message is at the disk, or before its transaction commits, or while a branch is in doubt; the tag used again at once and the second message known by it; the same message sent twice while the first, or the commit of its transaction, is at the disk stored once and answered no sooner; one that never reached the disk no answer for the next |
| `RemovedSubscriptionTest` | what a removed subscription takes with it: publications still in an open transaction or a branch in doubt, whether or not another subscription has the name by the commit; a branch left with nothing in it still in doubt after a prune; one that stays removed after a prune has taken the record that made it; and two who remove it at once |
| `RetiredSubscriptionTest` | a subscription that is not durable ending while it is in use: nothing more delivered to it, what is out still settled, its queue going when the last of that is, and whether the next subscription of its name may have the queue |
| `LeaseOwnershipTest` | whose a delivery is once its lease has run out: every way of settling, returning, holding or resuming a message tried with the number of a delivery that is over, while somebody else has the message; a late one that counts in a transaction because nobody had been given it; and a transaction that cannot be prepared because somebody had |
| `AmqpLeaseTest` | the same as an AMQP client sees it, two of them on one queue: told `released` for what was too late and `accepted` for the rest of the range, a handle used again by another link, a commit refused because of one message in it, a consumer slower than its prefetch that still gets through its queue, a message it has twice, answered twice in every combination of inside a transaction and out, and ahead of a rollback that is still at the disk; and what links that have closed had been sent, of which a recent one still counts in a transaction and one older than the session remembers does not |
| `WaitingGetsTest` | a get that stops waiting in the instant its message has been taken: back on the queue at once, with neither count moved; nothing kept about a queue nobody waits on any more, and a consumer that joins as the last one leaves still found |
| `HttpWorkersTest` | who is cut off to make room on an HTTP port, and that a request being answered never is, and that a client taking a long answer a piece at a time is not |
| `ReplicaTransactionTest` | a replica with a transaction it has seen only part of: restarted, made to repair its log, and stepped down after preparing it, each followed by the leader's commit or rollback and then by a failover, to see what it really had; one the leader abandoned, before its log was pruned and it went on in a cluster or alone; and logs made by hand, each read by a leader and sent to a replica, in which an epoch is stated in the middle of a transaction, to say which of them is over |
| `SteppedDownTest` | what a broker still has in hand when it stops leading: a commit and a put held between the disk and the queues while it is told to cut its log back, start it again or add to it, which waits; the cached body of a message it had to give up, under an id the next leader has used; and what was in no log, which goes when another leads and stays when none does: messages, subscriptions, leases, and a branch prepared with nothing in it |
| `AmqpReloadTest` | a right taken away in use: a consumer, a producer, a publisher and a subscriber each stopped at the next thing they do, one link closed and the connection left, a settlement refused and its message back on the queue; a transaction spoiled by a message refused or a settlement, whichever way it was sent; what was on its way answered before the link is closed, and what is settled after it; what comes after a session or a link has gone: an answer that was at the disk, a link closed over a verdict on more than is remembered, and the client's end for a session this broker ended; a subscription judged by the topic it has now; and a reload that changes nothing changing nothing |
| `AmqpEndedSubscriptionTest` | the four ways an AMQP subscriber can go, each taking a subscription that is not durable with it and leaving one that is |
| `TopicRightsTest` | what a rule lets somebody subscribe to, read, publish and remove, natively: a filter wider than its rule, a put past the topic, and refusals that say nothing about what is there |
| `UsersReloadedTest` | a user file read again while its users are connected, over both protocols: one removed, one changed and one left alone; one that has not signed in yet; a mistake in the policy, which keeps nobody connected; and somebody who removes themselves, answered first |
| `AmqpClaimOwnershipTest` | whose a claimed delivery is, with two signed-in users who give the same container id, link name and tags: neither one's message swallowed, listed or given up by the other, on one queue or two; a user and queue, or a container id, chosen to read as somebody else's claim; one link name on two queues; a publication never taken for a resend; claims filed as 0.3.2 filed them still answered for, released, and kept to their queue; the claims nobody would give up — sent as settled, or at the disk as the link closes, or as the connection goes — not kept; and a message in several frames keeping the tag of its first and the settlement of any |
| `AmqpConsumerRecoveryTest` | link recovery in the **consuming** direction, frame by frame for the same reason: a dropped consumer's deliveries kept rather than requeued, a reattach handed the same messages under the same tags with `resume` set and new ids, nothing held under the default expiry policy or any of the other three, a closing detach releasing what a suspending one keeps — including a suspension another connection left under the same link name — the granted hold echoed back and capped, `durable: 2` clamped to 1, resumed deliveries pumped before new ones, a tag never reused while the delivery holding it is open, a hold that ran out not reported and redelivered as new, links kept apart by name and by container, and a pre-settled link having nothing to hold. Plus the hold ending by running out rather than by being detached: in the order production sees it, where the core has already reclaimed the leases and the sweep has only its own record left to clear and nothing to write; in the order it must survive, where the core has not swept yet and the sweep hands twenty deliveries back for one force; and a hold half way through its sixty seconds left exactly where it is |
| `IdRangesTest` | runs of delivery ids beside a plain set of the same ones, twelve thousand random steps of adding and taking |
| `AmqpLinkRegistryTest` | the two ways a suspension ends badly: the hold running out, and a thousand links holding at once. Every method hands back what it dropped, because a delivery this class forgets is a message nobody would ever put back |
| `AmqpBackoutCountTest` | what a returned delivery counts: a dropped connection blaming nobody, a twenty-message prefetch coming back as twenty untouched messages rather than twenty failures, eight reconnections not dead-lettering a message no consumer ever looked at — and, the other half of the bargain, a consumer that never succeeds still bounded. Plus each outcome counting what it says it does: `rejected` a backout, `released` nothing at all, `modified` whichever its `delivery-failed` flag claims |
| `AmqpUnsettledMapInteropTest` | the attach's unsettled map handed to **Qpid Proton's own encoder and decoder**, both directions. The one new structure on the wire, checked against a codec written by people who have never seen this broker — because milestone 10 twice shipped a frame this one round-tripped perfectly and no real peer accepted |
| `AmqpSecurityInteropTest` | the same client against an authenticating TLS broker: a correct password putting where its role allows, a wrong password and an unknown user refused in **identical** words, a producer refused a consumer link and vice versa, a queue outside the policy refused, a client told why when a right it is using is taken away, and no credential reachable through a frame's `toString` |

The TLS tests use real certificates, generated per run by `TestCertificates` rather than committed:
a checked-in certificate means a checked-in private key, which then lives in every clone, CI cache
and backup of both — and it expires, which is a poor way to learn about it.

`RecoveryTest` and `LogPruningTest` are the suites that matter most, and for the same reason. A
clean `close()` rolls transactions back and forces the log, so reopening after one proves very
little; reopening after a kill proves the guarantee. Pruning deserves the same treatment twice over,
because everything else in the core is additive — a bug there costs disk, while a bug in pruning
costs messages, and the loss would not surface until the next recovery, possibly months later, on
the one restart that mattered.

## Roadmap

**The original list is finished.** Milestones 1 to 10 are complete: the durable core, the wire
protocol and listener, the Java client, the Jakarta Messaging provider, security, operations,
single-leader replication, leader election by consensus, group commit, and AMQP 1.0.

Milestone 10 was the first one measured against something outside this repository, and that is worth
recording: the codec passed fifty-nine of its own tests while being unusable by any real client,
because a list where the specification says array round-trips perfectly through a codec that makes
the same mistake twice. Everything after this that claims to interoperate should be built the same
way — against somebody else's implementation, early.

What is left is no longer a feature list. The pieces of work the measurements pointed at are done:
the paged message store in milestone 16, the put continuation in 17, the acknowledgement and commit
continuations in 18, the rejection in 21, the AMQP listener in 19 — where the conversion turned up both a deadlock that
had been in the broker since 17 and a lost delivery claim, neither of which any existing test could
see — and the rollback in 20, which turned out to be a batching problem wearing a threading problem's
clothes: its abort record never needed forcing, and the redelivery records that did were being forced
one at a time. Transactions over AMQP, which milestone 10 called out as the one
absence a user was likely to notice, are done: a coordinator link, `declare` and `discharge` mapped
onto this broker's own transactions, and an answer for every way a `discharge` can fail to arrive.
Link recovery followed in milestone 12, in the direction where it changes an outcome the
application cannot change for itself: a producer's resend. Milestone 13 did the consuming direction,
which is a weaker promise on purpose — a dropped connection, not a dead broker — because the stronger
one would make every delivery cost a disk write to buy something a consumer can already do with
`Message.id()`. Milestone 14 is what milestone 13 turned up by being tried: holding a consumer's
deliveries made it obvious that *returning* them had been counted wrongly all along. A delivery that
came back with nothing said was counted as a reported failure, and a client that prefetches a
thousand messages turns one dropped socket into a thousand failures — five reconnections from
dead-lettering work nobody had read. The counts are now two, and only the one a consumer speaks for
reaches `maxRedelivery`.

Milestone 15 was three small corrections that the previous two turned up, and each one is the same
shape: a broker that was blaming the wrong party. `relaymq-admin get` handed a message back with a
nack, so browsing spent a message's tolerance for poison — a native `Release` fixed that. A JMS
session closing handed its untouched messages back by letting their leases lapse, which is correct
but slow, so it now releases them outright, except the ones a listener actually failed on. And every
settlement now checks that the session asking is the one holding the lease, refused in words that do
not say whether the message is held elsewhere or never existed — a consumer should not be able to
acknowledge another's work, or map the queue by the shape of the refusals.

Milestone 9 was written down as "breaking up the single lock, group commit, and a paged message
store", and only one of those three turned out to be the work. Group commit is done, measured, and
described in [Throughput](#throughput). The lock did not need breaking up: with the flush outside it,
the same code runs at 65,000 to 110,000 puts a second through that lock, which is far above anything
the wire path delivers — so splitting it now would be effort spent against a number that is not the
limit, and the measurement is in the repository for whoever disagrees.

The paged message store was the third of those three, and milestone 16 is it. It turned out not to
be a cache problem at all: the body of a persistent message is already on the disk, written there
before the queue sees it, so the work was to stop keeping a second copy rather than to build a
pager. The queue holds a locator; the body comes back off the log on delivery, checksum and message
id checked. A bounded cache in front of it means the ordinary drain-immediately case never touches
the disk, and nothing about correctness depends on that cache existing. See
[The log is the message store](#the-log-is-the-message-store).

Milestone 17 is that continuation, and it is the last item the measurements had been pointing at
since milestone 9. A put now appends its record, registers to be told when the force lands, and
gives its thread back; one committer thread forces for everybody who registered. The pool no longer
bounds how many writes can be at the disk, and on four threads the same code went from 1,707 puts a
second to 228,761 — see [Taking the thread out of the
wait](#taking-the-thread-out-of-the-wait). It is also the first change here that made something
measurably *worse*: a lone producer waiting for each acknowledgement pays two thread hand-offs and
gets about half the throughput it had. That is written down in [Known limits](#known-limits) rather
than left for somebody to discover.

Milestone 18 is the other two. An acknowledgement and a commit have the same three steps as a put, so
the mechanism was already built; what the work turned out to be about was not the disk at all but
what a *session* remembers. Both of them change per-connection bookkeeping — an acknowledgement
gives up a lease, a commit gives up a transaction — and a put does not, which is why milestone 17
never had to think about it. Moving that bookkeeping into the continuation, where it looks like it
belongs, opens a window a pipelining client can reach into: a `Release` sent behind an
acknowledgement could hand back a message already acknowledged on the disk, and a `Put` sent behind a
commit could join a transaction already committed. Both were confirmed by writing the test, making
the change, and watching it fail. So the bookkeeping happens on the calling thread, before the wait,
and `acknowledgeAsync` returns its answer and its wait as two separate values to make that possible.

Looking for that window turned up something older and worse. A connection is pinned to one broker
thread, and `Session` had been relying on that for its thread safety since the beginning — but a
parked `Get` has been satisfied on a *different* thread ever since long polling arrived, and it adds
a lease when it succeeds. `Session` was two threads writing plain collections, and a disconnect
walking the lease map could meet a `ConcurrentModificationException`. That is fixed, with a test that
fails every run against the old version. It predates milestone 18 by seven milestones; the
continuations only made it visible.

Dynamic membership — adding or removing a broker without stopping the cluster — sat outside that
list for seventeen milestones, on the grounds that it needs joint consensus, which is a second
decision procedure as subtle as the first. Milestone 27 is that procedure: see [Changing who is in
the cluster](#changing-who-is-in-the-cluster). The membership is now a log record rather than a line
in a configuration file, which is the whole of it — everything else follows from the fact that a
record is replicated, ordered and recovered like any other, and a configuration file is none of
those things.

What the work actually turned out to be about was not the two-step procedure, which is short and
follows the paper. It was everything that had been reading the membership out of the configuration
file without saying so. A write concern expressed as "one replica" cannot notice that the cluster
grew; an election that counts how many brokers said yes cannot answer the question a joint
configuration asks, which is *which* ones; a leader standing itself down for want of a majority was
comparing against a number computed at start-up. Each of those is a line or two, and each of them is
the difference between a cluster that changes its membership and one that quietly stops agreeing
about what a majority is. The mutation campaign found that the two halves of the write concern were
covering for each other, which is the sort of thing a cluster test cannot see.

The other half of the work was the new broker. Raft implementations ask for an initial peer list and
it is tempting to read that as the cluster; a broker that did would be a cluster of one, electing
itself leader of an epoch the real cluster is already using. So a joining broker adopts nothing,
votes for nobody and stands for nothing until a membership record reaches it. A mutation that let it
stand survived the first campaign, which is to say nothing was checking the most dangerous thing in
the milestone, and the test that now does it starts a joiner with no cluster to reach at all.
Milestone 28 is what that one left behind. Dynamic membership worked only on a cluster young enough
to hold its whole log, because a broker joining a cluster that had pruned could not be caught up at
all — and neither could one that had merely been switched off too long. The answer to both was a
line in this file telling an operator to copy a data directory by hand.

The interesting part was how little needed building. The obvious design is Raft's: a snapshot format,
a writer, an installer, a chunked transfer. None of it was necessary, because a prune already
produces a log that describes the whole world — it re-states the epoch and the definitions before
deleting anything, and milestone 28 added the membership to that list. So a snapshot is the log, the
transfer is the ordinary fetch, and installing it is replay. The only new state is an epoch floor the
replica is handed rather than computes, and that machinery existed already because pruning needed it.

What it cost was one bug that no unit test could have found: the leader cannot date the record below
its own base, so it read a reseeded replica's first fetch as a disagreement and sent it back to the
base it had just reached. Both halves were right and the pair looped for ever. The integration test
saw it in the first run, which is the argument for having written one.

Milestone 33 is two-phase commit, and it is the durable core of it: prepare, in-doubt recovery, and
resolution by branch, with the wire protocol, the administration API, the CLI and the console on top.
The core first and deliberately, because every remaining surface is a mapping onto it — JMS's
`XAResource` and AMQP's distributed `declare` are next, and the AMQP listener still answers a
`global-id` with `amqp:not-implemented` until then. What the work turned up is that the interesting
half is not the prepare record at all but everything that has to stop happening once it is written:
the lease sweeper, the poison-message sweeper, the disconnect that rolls back a session's
transactions, the shutdown, the step-down, and the end of recovery where an open transaction's
buffered records are thrown away. Six paths that all meant "nobody is waiting for this, let it go",
and every one of them had to learn the exception.

Milestone 34 is the first that adds no capability at all. It is three refusals — a full queue, a
disk below its floor, one connection too many — and it exists because the audit that asked what
stood between this and something a customer could run found that every bound in the broker was one
the operating system would enforce. The design question in each case was not where to put the check
but what must never meet it: a commit, an acknowledgement, a redelivery, a replica's fetch, an
administrator's login. A limit that can refuse the thing that would relieve it is a way of making an
overload permanent, and most of the code and nearly all of the tests are about those exemptions
rather than about the refusals.

Thirty-four mutations, and three of them are worth more than the thirty-one that were simply caught.
One survived: nothing checked that a message held by a *prepared* transaction still occupies its
place, which is the case where a place can be held for as long as a transaction manager stays down.
One was caught by the wrong test: the broker was changed to leave a refused client's socket open,
and the test asserting that it hangs up went on passing, ten seconds late, because the shared test
client read a timeout as a closed connection — and had been doing so for every assertion of that
kind in the suite, the authentication tests among them. And one did not fail but hung the suite
for ten minutes: the off-by-one in the depth comparison let a second put past a gate the test was
holding shut, the assertion failed with that put's apply stranded, and a broker with a record
written and unapplied cannot close. The test now judges after the gate is open. The same run showed
the AMQP listener counting a connection a moment after telling its client the connection was open,
so that a count read at once could be one short; it now counts first.

Milestone 35 is the upgrade path, and most of it was deciding what not to build. The audit's word
for the gap was a migration tool. What a customer needs is narrower and better: that the release
they install opens the directory the last one left. A broker that reads every older format where it
lies needs no tool, has no half-migrated state to crash in, and takes as long as a restart; the
reasoning is under [Upgrading](#upgrading).

The log already read older records, by a device as old as the delivery key — append the field, read
a default where an older record ends. What it did not have was the other direction, and it did not
have it because the version number was being saved for changes an older build could not parse, which
are the changes that need no version number. The ones that need it are the ones an older build
parses *happily*. So the version is now raised for every change, an older release refuses at the
header before replaying anything, and the decoder refuses a record with bytes left over.

That last check found something before any mutation did. `readsAPutFromAnOlderLog` — the test this
README cites for "an upgrade is not a migration" — built its older record by taking one byte off a
current one. That was right when the byte was the last field, and stopped being right when a count
was appended behind it: for some milestones the test had been decoding a record that ended three
bytes into a field, which no build ever wrote, and passing, because the decoder read a default
there too. It now removes what was actually added, and a record ending inside a field is refused.

Eleven mutations, all caught, and two of them are the reason the fixtures exist. Swapping two fields
of a put in the encoder *and* the decoder left all thirty-four of `RecordCodecTest` and all fourteen
of `RecoveryTest` passing, as it must: both halves moved together. `ReleasedFormatTest` failed on
record 0, and `UpgradeFromReleaseTest` failed five of its seven tests. Appending a field to a purge
record, with the decoder taught to skip it, passed everything except the one assertion written for
it: that a build calling its format 1 writes what 0.1.0 wrote.

There is no format 2 to upgrade to, so the build was made into one: the constant set to 2 and
nothing else changed. `FormatAndProtocolTest` failed, as it is there to, because the protocol version
had not moved with it. With that one set aside, `UpgradeFromReleaseTest` passed all seven — the real
broker opened the 0.1.0 directory, served it, wrote its own records into a second segment stamped 2,
restarted over both, and left the 0.1.0 segment byte for byte as the release wrote it. Take away the
rule that an older segment is never appended to and the same run fails on exactly that segment. So
the first real format change has been rehearsed with everything but a second format.

And once by hand, as two processes: the distribution this tree builds, started from its own script on
the directory the 0.1.0 process had been killed over, recovered thirteen messages across seven
queues from forty-six records with two transactions in doubt, and gave `relaymq-admin` the message
that had been in flight. Pointed at a copy with its header changed to format 2, it printed the
refusal above, exited 2, and left the file as it was.

The fixtures nearly did not arrive. The rule that keeps data directories out of the repository,
`*.seg`, kept the one that was meant to be in it out too, and a build on a clean checkout would
have failed for want of a file every local build had. It was seen in `git status`, not by a test,
and no test could have seen it.

Not covered: the line a replica logs when its leader is on a newer release, and two real releases in
one cluster, since there has only ever been one format. And the wire protocol still demands equality
at the handshake, so a release that moves `Protocol.VERSION` moves every client and every broker at
once. That was the largest thing an upgrade could still cost, and it is milestone 36.

Milestone 36 is the agreement on a protocol version, so that an upgrade can be taken one broker at a
time. The negotiating is small: a range in the `Connect`, a `min`, and a codec that knows which
version it is writing. It had to be small, because the releases it has to work with were already
out, and the whole design is a way of saying something new to a program that will not be changed.
What was not small is what it stands on. A cluster of two releases asks questions a cluster of one
never does, and most of the milestone is the answers.

The rehearsal is three brokers of the published 0.1.1 replaced one by one by this build, under load.
Made harder, with messages of a mebibyte written while each follower was down, it was also run with
the old release replacing the old release, and that failed. **A 0.1.x follower that is behind by a
run of large messages may never catch up.** The leader collected records until they passed the limit
and not until they reached it, the answer did not fit in a frame, and an answer that does not fit
was dropped without a word. Nothing in this suite had put a follower that far behind. The leader now
stops short, a dropped answer is an error, and the follower asks for less, which is what gets it
past a leader that has not been upgraded.

The review of the change found more than the change had put in, which is a statement about reviews.
That a candidate could write its own name over a vote it had just given another: two leaders in one
epoch, and the one guarantee the whole of replication rests on, open in both releases and closed by
a lock whose own comment said it was already held. That a follower counted a leader it was refusing
as a leader it was hearing from. That one connection could try two hundred passwords, on both
listeners, and that on the AMQP one it could leave the password out and still be given a session.
That a client which never read could fill the broker's memory before it logged in.

And it found one that the change *had* put in, which is the one to remember. The fix for the large
batch stopped reading before the record that would not fit, inside a segment; the loop around it,
which had been right for as long as the only way to stop was to be full, went on to the next segment
and found a small record that did. A batch with a hole in it is applied without complaint, because a
replica numbers what it is given by counting. The test written with the fix asked whether the batch
was the right length. The one that caught it asks, from every position and for every limit, whether
it is the next records and all of them.

Two more reviews of the finished change found as much again, and most of it was older than it. On the
listeners it was ways of using up the broker's memory without logging in, and a session that outlived
being thrown out. In replication it was faults that need two failures close together and could each
cost an acknowledged write its second copy or its existence: a vote decided on a log that was still
growing, a write acknowledged by a leadership it was not made in, a replica told to throw away far
more than was wrong. None of them had been seen to happen. What became of them is under
[Epochs](#epochs) and [Wire protocol](#wire-protocol), and what is left is under
[Known limits](#known-limits).

Seventy-three mutations, and all of them are caught, three only at the second try. One put the client
back to abandoning a broker that left in the moment of reconnecting, and a test that did exactly
that a hundred times passed every time, because the moment is a few microseconds long and it never
landed in it. The step was taken out into a method of its own and is now handed a connection that
has already closed. Another gap was in the test that holds version 12 to what 0.1.x reads: the
frames it compared were the ones that had not changed, so a version 13 field written to a version 12
peer went past it. Two more were in the tests of what the reviews found: a voter that elected the same
broker again so quickly that its second leadership tidied up after the first, and a follower that,
told to discard an epoch, could have discarded it a record at a time and arrived at the same place.

Milestone 37 began as a question: read as somebody who has to run it, what does this product lack,
and what in it is wrong? The largest answer was outside the broker. The brokers of a cluster elected
a new leader in seconds, and a client that had been given the old one's address stayed with it. It
takes them all now, and [follows the leader](#following-the-leader), including away from one that
has lost its power and so says nothing at all.

The rest is faults, and nearly all of them were old. What an AMQP client was told, and what any
client was told of a prepared transaction, was true of the leader's disk and not of its replicas',
because the wait for those sat in the native listener. A second broker on one data directory did its
damage before it was refused its port. A message was lost from the dead letter queue by somebody
looking at it, and a broker that had pruned its log with one waiting there did not start again. The
console could purge a queue other than the one on the button. A JMS listener could be stopped by a
message, or by a reconnection, and look alive.

Each piece was then given to a reviewer who had not written it, and the reviews found as much in the
fixes as the fixes had been for: a lock that kept a broker from starting under an account with few
rights, a leader that waited for nobody in its first moment, a claim on a prepared branch forgotten
one answer too early. The last milestone had said as much about reviews. About a hundred and fifty
lines were broken on purpose, and the tests that did not notice were as a rule those that reached
the right answer by another way.

Not covered: the lock on a data directory over a network file system, and a client following a
leader through TLS for long enough to be pinged.

Milestone 38 is what somebody meets before the first message: how the broker is given its settings,
and what starts it in the morning. A command line as long as a paragraph is an answer to neither.
The [settings file](#settings-in-a-file) has the flags for its keys and the same code to read both,
and the [service files](#as-a-service) are for systemd, Windows and a container.

The reviews found seventeen faults, and the worst were not in the broker. Unpacked as the
instructions then said, the release belonged to whichever user of the machine had the number 1001,
who could so change what the service ran. The Windows upgrade, followed as it was written, started a
broker with a directory of its own on an empty one. What a service does can only be seen where one
may be installed and killed, so CI does that, on Linux, on Windows and in a container, for every
push.

Milestone 39 is a [certificate renewed without a restart](#tls). Many certificates live for ninety
days, and soon for less, and each one meant a restart, which in a cluster is an election. The part
that reads the files again is small. Most of the work is in when not to: while one of the two has
been replaced and the other has not, or when what was put there is worse than what is in use.

One review tried the certbot hook in the instructions as it stood. It installed whichever
certificate had been renewed last, the web site's included, and it did nothing at all without a
permission that nobody had mentioned. Instructions are part of the feature, and nothing else tests
them.

Milestone 40 is the way back from the dead letter queue. Until now a message could be read there and
could be purged, and [sending it back](#sending-dead-letters-back) was a program for somebody to
write, with a transaction in it if they thought of that.

The move itself is the one that brought the message, the other way round, and was never the
difficulty. Everything found in review was about the rest: a long queue done in parts, whose first
messages failed again and came round before its last had moved once; who may choose where a message
goes that they were not allowed to read; and two faults in the dead letter queue itself, older than
this, of which one kept a broker from starting. Those two went out ahead of it, in 0.3.5.

### Known limits

- One lock serialises every operation except the `fsync`, which happens with it released; see
  [Throughput](#throughput). It is no longer what bounds throughput and breaking it up is not
  currently worth doing, but it is still a single serialised writer, and a workload that made
  in-memory work the cost rather than the disk would find it.
- **A single write is slower than it was.** Measured on the same machine, at one write in flight the
  continuation turns in roughly half the throughput of the blocking put it replaced — 941 against
  1,707 puts a second on one run, 1,509 against 2,124 on another — because an answer now crosses two
  thread hand-offs that it used to wait through on one thread. Everything these milestones buy is
  bought above that point. A deployment with a handful of clients that each wait for one
  acknowledgement before sending again is the case that pays and gets nothing back. The
  acknowledgement and commit rows are less clear-cut than the put's — at four in flight against four
  threads they came out slightly *ahead* on one run and behind on another — so for those two, treat
  "about the same at low concurrency" as the honest reading rather than a win — and the same for the
  rollback, whose two rows swapped places between runs. What the rollback did gain unconditionally is
  not a threading win at all: batching its redelivery records took a transaction of ten from eleven
  serial forces down to one, on the blocking path as much as the continuation.
- **A rollback during an AMQP teardown still blocks, on purpose.** A detach, an end or a dropped
  connection rolls back whatever that session had open, and then hands back the link's deliveries —
  which are the same messages a rollback returns. Nobody is waiting for an answer on those paths, so
  there is no latency to win, and deferring the rollback would let the two run in either order
  against the same in-flight messages. One thread held during a teardown is a cheap way not to have
  to reason about that.
- **A shutdown can refuse a write that is already on the disk.** A put written but not yet applied
  when the broker pool stops is refused, and its record may still be recovered. `close` drains
  first and waits five seconds for it, so this needs a disk that has stopped answering; what is left
  is the ordinary "may or may not have happened" of a failed put, and a producer that retries may
  duplicate.
- **A selector is answered by scanning, and the scan is the whole ready set when nothing matches.**
  There is no index on a property and there is not going to be a useful one at this layer: the
  predicate is arbitrary, the queue is ordered by arrival, and a consumer whose selector matches the
  tail of a deep queue walks everything in front of it on every `get`. That walk holds the one lock.
  A selector that matches a reasonable share of the queue costs about what no selector costs; a
  selector that matches one message in a hundred thousand costs a hundred thousand property
  evaluations for each attempt, and repeats them for the next. `relaymq_selector_scanned_messages_total`
  is in the metrics so this is visible rather than inferred — a scan count climbing far faster than
  the delivery count is the shape of it. The honest guidance is that selectors are for dividing a
  queue among consumers that each take a real fraction of it, not for finding one message in a large
  one; that is what a separate queue is for.
- **A durable subscription costs a message header per publication, and pruning cannot start until
  the slowest one has drained.** The body is written once however wide the fan-out, but each copy is
  a header, an id, a lease slot and an entry in the put-sequence index, and each pins the record its
  body lives in. A durable subscriber that nobody ever drains therefore holds a log segment open
  indefinitely — the same property an undrained queue has, but easier to create by accident, because
  a subscription outlives the application that made it and leaves nothing running to notice. Watch
  `relaymq_queue_depth` on the `RelayMQ.SUB.*` queues, and unsubscribe what has been abandoned.
- **A non-durable subscription's copies each hold their own body.** A non-durable subscription is
  backed by a non-persistent queue, which keeps bodies in memory because there is no record to point
  at. Fan-out to ten non-durable subscribers is ten copies of the bytes in the heap. Persistent
  subscriptions are the ones that scale with the disk; a wide non-durable fan-out of large messages
  is bounded by the heap, like any non-persistent queue.
- **The unshared-subscription rule is enforced per JVM, not per broker.** JMS says an unshared
  durable subscription has at most one active consumer. This provider refuses the second one within a
  connection's own process, where it has the state to do it. Two separate processes using the same
  client id and the same subscriber name will both be served, and will split the messages between
  them rather than each getting all of them — which is the shared behaviour, silently. Enforcing it
  properly needs the broker to hold the active-consumer lock, and the broker currently has no concept
  of an exclusive consumer at all; that is the piece to build, not a check to bolt on here.
- **Dead-lettering is off on a subscription queue.** A subscription's backing queue is defined with no
  dead-letter target, so a message that repeatedly fails there is eventually dropped rather than
  moved, and there is nothing to [send back](#sending-dead-letters-back). The alternative is a dead-letter queue per subscription, created implicitly, which multiplies
  the queue count by two for something most subscribers will never use. A subscriber that needs poison
  handling should subscribe and then forward, or wait for per-subscription configuration.
- **A subscription's selector cannot be changed, only replaced.** Because the selector is applied at
  fan-out, the broker holds no record of the messages a subscription declined, and a new predicate
  cannot be applied retrospectively to what is already on the queue. A resubscribe with a different
  filter or selector is refused rather than applied to half the data; unsubscribe and subscribe again
  if that is really what is wanted, accepting that the queue goes with it.
- **All twenty-nine of milestone 33's mutations were caught, two of them only after the prepared
  path's tests were extended, and both gaps were the same kind of gap.** Each was a test that set up
  the right situation and then stopped one step short of the step that would have shown the bug. The
  first: a prepared transaction that is *rolled back* across a restart. There was a test for a commit
  that survives a restart, so the commit side of the resolution record was covered, and the rollback
  side looked covered by symmetry — but a rollback that failed to clear the prepared buffer leaves the
  branch in the log's replay with its name already forgotten, and the next recovery adopts a
  transaction with no branch to prepare it under. Nothing failed until a test resolved the branch,
  crashed again, and reopened.
  The second is more interesting, because the first attempt at closing it did not work. The pin a
  recovered transaction installs over its own log records was mutated away, and the obvious test — a
  prune while a branch is in doubt — still passed, twice: once because the default 64 MiB segment
  meant the prune removed nothing at all and the test was vacuous, and then, with small segments,
  because a prepared *put* is pinned by the message index whether its transaction pins it or not.
  The pin only becomes load-bearing for a branch whose records nothing else holds: one that merely
  acknowledges, whose single other pin is the put record of the message it acknowledged, after a
  purge has taken that message away. That is the test now in place, and it is the shape worth
  remembering — a prune that erases a prepare record is a promise lost, and the broker cannot even
  tell afterwards that it made one.
- **One of milestone 31's twenty-two mutations survives, and it is the same defensive check the
  `Put` path already had.** `materialise` reads the record a message's body lives in
  and checks that it really is the record that stored *this* message — a `Put` whose `messageId`
  matches, or a `Publish` whose fan-out names the id. Removing the `Publish` half breaks nothing,
  and removing the `Put` half, which predates topics entirely, breaks nothing
  either: it was mutated to check. No test can construct the case, because the locator is *derived* from the
  record it points at, in memory and on replay alike. What the check defends against is a future
  bug that repoints a message at a valid record that is not its own — which CRC cannot catch,
  because the record is intact and only the pointer is wrong. It is kept, and it is honest to say
  it is unreached rather than to write a test that reaches around the type system to reach it.
  The other twenty-one were caught, three of them only after this milestone's tests were extended:
  a subscription authorized against its backing queue name rather than its topic (nothing had yet
  subscribed under a restrictive policy), a suspending detach unsubscribing (Qpid always closes,
  so only a hand-driven frame can suspend), and the four JMS subscription kinds composing to one
  name (nothing had yet asked for an unshared and a shared durable subscription under one name).
- **Both of milestone 30's sixteen mutations that survived were closed, and both for the same
  reason: a test reached the right answer without reaching the mutated line.** `LIKE` quotes each run
  of ordinary characters so a `.` in a pattern is a `.`, and it does that in two places — when a
  wildcard ends the run, and when the pattern does. The tests only reached the second. `v LIKE 'a.c'`
  holds no wildcard at all, so the pattern is one trailing run; and `v LIKE '%(x)%'` does reach the
  first, but it is a positive assertion, and an unquoted `(x)` is a capturing group that still
  matches the literal `x` — the mutant passed the test by matching for the wrong reason. A negative
  row with the special character before the wildcard closes it. The AMQP survivor was the echo: the
  attach reply reports only the filters actually applied, and replacing that with the filters the
  client asked for broke nothing, because every test attached either with a selector — where the two
  are the same map — or with no filter at all. A receiver told its `no-local` filter was applied when
  it was not reads a queue it believes excludes its own messages and is wrong about every message it
  then sees, which is the quietest kind of wrong. Two attaches carrying a filter this broker does not
  apply now cover it. Both gaps are the same lesson in different clothes, and it is worth stating
  plainly: a test that asserts the right outcome is not yet evidence that the code reached that
  outcome by the route you think, and a positive assertion is the easiest one for a mutant to satisfy
  by accident.
- **One of milestone 29's twelve mutations survived, and following it up corrected nothing but the
  comment.** The metrics endpoint answers `HEAD` by passing `-1` to the JDK's HTTP server, meaning
  "no body and no length". Replacing that with the real byte count breaks no test, and at first
  reading the mutant looked like the better version: RFC 9110 asks a `HEAD` response to carry the
  headers the equivalent `GET` would, `Content-Length` among them, and `-1` omits it. Measured, both
  forms omit it — the server suppresses the body for `HEAD` whichever length it is handed — and
  passing a length logs `being invoked with a content length for a HEAD request` on every request.
  The header can be forced by setting it by hand first, at which point the warning is the library
  saying not to. A scraper issues `GET`; a warning per `HEAD` to supply a header nothing reads is the
  worse trade. Equivalent, then, and the reasoning is at the line because the next person to read it
  will have the same idea.
- **Two more of milestone 29's survived the first pass and were closed, both for the same reason:
  the suite could only produce healthy numbers.** Dropping the overflow from the fsync histogram's
  `+Inf` bucket changed nothing, because every fsync in the tests was fast and the overflow bucket
  was empty — so a disk that stalls, the one case the histogram exists for, would have had its
  quantiles quietly wrong. Removing the defensive copy from the stats record survived for its own
  version of the same thing: the accessors also copy, so the test could not tell which copy was
  doing the work. The histogram renderer is now a static function of the timings rather than of the
  broker, so a test can hand it a two-second fsync this machine will not produce.
- **One of milestone 28's twelve mutations survived, and the analysis is more interesting than the
  gap.** A reseed writes its epoch floor *before* it deletes the log, and swapping the two breaks no
  test. The crash window that order appears to protect turns out to be closed by something else: a
  prune re-states an `EpochBegin` as the first record of the surviving log, so a replica that died
  between the deletion and the floor comes back with an empty log, claims to hold nothing below its
  base -- which the agreement check grants vacuously -- and is handed the epoch back in the first
  record it is sent. What the order really protects against is the floor write *failing*, where
  writing it first means the log is still whole and the broker simply tries again; nothing in these
  tests makes a consensus write fail. The order costs nothing, so it is kept on the argument rather
  than on the evidence, and the comment at the line says exactly that.
- **One more survived the first pass and was then closed, which is the one worth having run the
  campaign for.** Leaving the forced-durability mark where it was, above the base a reseed renumbers
  to, broke nothing. That mark is what `isDurable` answers from, so a follower would have reported
  records durable that no disk had promised to keep -- a write concern satisfied on data that is not
  there. Every test in the milestone passed, because none of them asked the log what it had forced.
  One that does now exists.
- **One of milestone 27's mutations survived, and it needs a failure at an exact instant.** The
  driver waits for the joint configuration to be committed before it writes the destination, which is
  what Raft requires; removing the wait breaks no test. It cannot: in any run where nothing fails,
  the joint record commits in milliseconds and the two orders produce the same log. The difference
  only shows when a broker dies between the two records, and arranging that at the right instant
  needs a hook into the driver that nothing else would use. The wait is kept, commented with what it
  is for, on the same no-failing-test-to-show basis as the body-read check further down this list.
- **Two more of milestone 27's survived together, and that is the finding.** The write concern is
  checked twice -- `acceptingWrites` before a write is attempted, `isReplicated` after it is written
  -- and making either one ignore the membership broke nothing, because the other still enforced it.
  The cluster test that was written for this watched a write be refused and could not say which check
  refused it. They are separate properties, so they are now asserted separately and directly in
  `ReplicaRegistryTest`, which kills both. Redundancy between two checks is worth having; a test
  suite that cannot tell them apart is not.
- **One of milestone 19's mutations survived, and it is a redundancy rather than a gap.** An AMQP
  continuation re-posts itself onto the connection's own executor, and replacing that with
  `Runnable::run` breaks no test — because the queue manager already completes every one of these
  futures from inside the task it posted to that same executor. It is kept because nothing in that
  class's contract promises it, and because there is one case where it does not hold: when the
  executor refuses the apply during shutdown, the failure is completed on the log's forcing thread,
  and the hand-off is what stops a shutting-down broker touching link state from there. Commented
  where it sits.
- **Two of milestone 17's mutations survived**, both deliberately. Dropping the re-check in
  `awaitDurable` costs a redundant force and changes no behaviour, and dropping the failure of
  leftover waiters in `stopCommitter` is unreachable while `close` drains its writes first. Both are
  commented where they sit, with what they are for and why nothing fails without them.
- **A persistent message's body is paged; its properties are not.** The body comes off the log on
  delivery, so a backlog is bounded by the disk — see [The log is the message
  store](#the-log-is-the-message-store). The envelope stays resident: id, queue, priority, enqueue
  and expiry times, both delivery counts, the locator, and the application properties. Properties are small and paging them
  would push the log through `Message.properties()` everywhere it is read, which is most places; a
  deployment that puts kilobytes of properties on millions of queued messages would still find the
  heap.
- **A non-persistent queue holds its own bodies, with no bound.** There is no log record to read
  them back from, which is what non-persistent means. Depth on such a queue is the application's
  problem, and a producer that outruns its consumer on one will exhaust the heap exactly as before.
- Pruning bounds the *log*; a queue nobody drains still pins the segments its messages are in, so an
  abandoned queue costs disk indefinitely. It no longer costs memory.
- **One check on the body read path has no test behind it.** Before a body is handed out,
  `materialise` confirms the record it read really is the put of *this* message. No test reaches it:
  doing so means building a message that points at another message's record, which nothing outside
  the queue manager can do. The frame length and checksum catch a locator gone wrong in every way a
  test can produce; this catches the one they cannot, and it is kept on the no-failing-test-to-show
  basis that delivering another message's body under this message's id would be silent.
- **A benchmark is not a performance guarantee.** Every figure quoted here came off one Windows
  laptop, and the throughput columns move by a factor of two between runs on that same machine. The
  records-per-flush ratio is the part that is stable, because it measures the mechanism rather than
  the disk. Nobody has run this on server hardware, and no figure here should be read as a capacity
  number.
- Pruning drops whole segments only, so a long-lived unacknowledged message pins every segment from
  its own onwards, however much of what follows is redundant. Compaction — rewriting a segment
  without its dead records — would fix that and is not done.
- **The abandonment limit is a backstop, not a diagnosis.** A consumer that crashes on a message
  rather than reporting it gets `maxAbandoned` attempts — 100 by default — not `maxRedelivery`, and
  the broker has no way to tell that crash from a network it was unlucky with. The limit stops the
  loop; it does not stop it quickly. A consumer that wants the fast answer has to say `rejected`,
  which is what the outcome is for.
- Queue statistics are rebuilt from the log, so `totalEnqueued` and `totalAcknowledged` reset across
  a restart and shrink after a prune. They describe the current log, not the broker's lifetime.

AMQP 1.0, specifically. Each of these is refused with a reason rather than ignored; see
[What is deliberately not supported](#what-is-deliberately-not-supported):

- **Transactions are local, not distributed.** A `declare` carrying a `global-id` is refused; there
  is no two-phase commit and no XA. An application that needs one transaction to span this broker
  and a database has to arrange that itself.
- **Recovery is durable in one direction only.** A producer's resend cannot create a duplicate,
  across a broker restart included. A consumer's deliveries are kept and resumed under the same tags
  across a dropped *connection* when its source asks for it, but not across a restart of the broker:
  consumers are still at-least-once over that failure and still deduplicate on `Message.id()`. That
  asymmetry is deliberate — a consumer can dedupe for itself, a producer cannot — and making it
  symmetric would mean a log record per delivery, which is the cost producing pays and consuming
  does not.
- **No dynamic nodes, and no filter but the JMS selector.** Another filter is not refused: it is left out of
  the source the broker answers with, which is how AMQP says that it is not in force.
- **Delivery does not wait for a consumer to read.** A consumer is sent as much as it gave credit for,
  and what its socket will not take waits in the broker's memory. One that gives a great deal of credit
  and reads nothing can put a whole queue there, so an account that may consume is one to trust.
- **SASL `PLAIN` and `ANONYMOUS` only.** No `SCRAM`, no `GSSAPI`, no `EXTERNAL` — so a client
  certificate authenticates the *channel* but cannot by itself name the principal.
- **A message that does not fit the projection is readable only over AMQP.** It is kept byte for
  byte and comes back to an AMQP receiver unchanged, but a native consumer or the administration CLI
  reading that queue gets the encoded message rather than a body. Which shapes those are is listed
  under [How an AMQP message lives in an RelayMQ queue](#how-an-amqp-message-lives-in-an-relaymq-queue).
- **`max-message-size` is advertised but not enforced.** A fragmented message is capped at 16 MiB in
  assembly, which bounds the memory a single delivery can take but is not the limit the broker told
  the client about.
- **The idle timeout is fixed at 60 seconds** and heartbeats are sent at half whatever the peer
  asked for. Neither is configurable.

Availability, specifically:

- **Split brain is prevented between brokers, not against configuration.** A cluster that elects
  cannot produce two leaders by itself, but inconsistent peer lists, a `--role leader` beside a
  cluster, or `promote --force` on a member still can. See
  [What this is not](#what-this-is-not).
- **An election takes seconds, and during it there is no leader.** Writes are refused with
  `NOT_LEADER` until one is chosen. A client has to retry; nothing is queued on its behalf.
- **The metrics endpoint is unauthenticated and serves plaintext only.** That is the scraping
  convention rather than an oversight, and the listener is off by default and binds the broker's own
  address; but there is no TLS on it, no token, and no way to ask for either. A deployment that needs
  the scrape to cross an untrusted network needs something in front of it.
- **Metrics counters do not survive a restart**, by design: a scraper reads the reset correctly and a
  counter that survived one would hide the restart. What this does mean is that `increase()` over a
  window containing a restart undercounts, which is true of every Prometheus exporter and is worth
  knowing before somebody bases a billing figure on one.
- **There is no JMX.** Prometheus covers the monitoring case and JMX would be a second surface
  exposing the same numbers, with an RMI port and a serialization protocol to go with it. A
  deployment whose tooling is built around JMX has nothing here.
- **A scrape walks every queue.** The cost is proportional to the number of queues, under the queue
  manager's lock for as long as it takes to copy their counters. With thousands of queues and an
  aggressive scrape interval that would start to matter; nothing here caches or samples.
- **A reseed resends the leader's whole surviving log.** A replica that falls behind the leader's
  oldest record repairs itself now rather than needing an operator, but it does it by discarding
  everything and refetching from the leader's base — so the cost is the size of the leader's log, over
  the network, however little of it that replica actually lacked. Keeping the overlap a replica
  already holds would need the leader to be able to date records below its own base, which is exactly
  what pruning destroys.
- **Nothing in the broker may interrupt a thread that writes to the log.** A Java `FileChannel` is
  interruptible, so interrupting a thread inside a channel operation closes that channel
  permanently — and the next `force()` then fails with `ClosedChannelException`, which during a
  shutdown means the log is not flushed. Both background threads (consensus and housekeeping) are
  stopped by a flag and a monitor and joined, never by `interrupt()` or `shutdownNow()`. Any new
  background thread has to follow the same rule; it cost three failures in five stress runs to find
  the first time. `HttpWorkers` does interrupt, and only a thread that is waiting for a caller's socket;
  it takes the lock a handler takes to say that its request has arrived.
- **A follower does not prune**, so its disk use is bounded only by its leader's, and a leader does
  not fold its replicas' positions into the prune horizon. A replica that is down therefore gets
  pruned past, and repairs itself by reseeding when it returns.
- **A replica is only ever one hop from the leader.** There is no chained or cascading replication,
  so every replica's fetches land on the leader.
- **Promotion does not demote the old leader**, because it cannot reach it — that is usually why it
  is being promoted. In a cluster that ends by itself: the old leader stands down on seeing a higher
  epoch, or when it has had no majority in contact for twice the election timeout. What it
  acknowledged meanwhile is lost, which is why that takes `--force`. With fixed roles,
  restarting it with `--role follower` is what stands it down, and until then it still believes it
  leads.
- **A replica's position is remembered only while the broker runs.** A leader restarted with its
  replicas attached counts nobody until each has fetched once, so its first writes are refused under
  a write concern. Correct, but it reads as an outage for a second or two.
- **The write-concern timeout is not configurable**; it is ten seconds.
- **Discarding an uncommitted membership change does not undo it.** A leader that wrote one, failed
  before anybody had fetched it, and came back as a follower has the record cut from its log and goes
  on counting by it. If it is elected later it finishes the change. `relaymq-admin replication` on each
  broker shows who disagrees, and making the change again, or undoing it, puts it right.
- **`promote --force` at the moment a broker is about to stand for election** can leave it leading
  and not knowing to stand down for a later epoch. The moment is a few milliseconds long. Restarting
  the broker ends it.

Security, specifically:

- **A client certificate authenticates the channel, not the user.** With `--tls-client-certificates
  required` a client must hold a certificate from the configured authority, but the certificate does
  not map to a principal: a password is still needed for that. Deriving the principal from the
  certificate's subject is the obvious next step and is not done.
- **No revocation checking.** No CRL, no OCSP. A certificate withdrawn before it expires is still
  accepted until it does.
- **PBKDF2, not Argon2.** PBKDF2 is in the JDK; Argon2 is the better algorithm and would mean a
  dependency with native code. The encoded hash names its algorithm precisely so another can be
  added beside it without invalidating what is already written.
- **Guesses at one password from many addresses are each counted where they came from.** Every address
  gets its own five and then its own dozen an hour, so somebody with a thousand machines has a thousand
  times as many. Counting them together would let that same somebody lock the user out. At an address
  the user signs in from as well it is fifty-odd an hour, which is the address's limit. A password that
  is long and used nowhere else is what stands up to this; the limit is for the ones that are not.
- **A burst of guesses gets in more than the limit says.** A guess is counted once it has been looked
  at, so whoever sends hundreds at the same moment, on as many connections, has as many looked at beyond
  the limit as the broker has threads for logins: a few dozen on a small machine and up to 132 on a
  large one, once an hour.
- **Clients that all come from one address are limited as one.** Behind a proxy or a load balancer that
  hides where a connection came from, somebody guessing at a user keeps that user waiting for everybody
  who arrives the same way, and past fifty different guesses in an hour keeps everybody waiting. Forwarded addresses are not believed, because anybody can send one. Raise
  `--max-login-failures` there, or limit logins in the proxy and switch this off.
- **Successful data operations are not audited.** Authentications, denials and administrative
  operations are recorded — purging a queue is exactly the kind of act that has to be attributable
  afterwards — but a successful put is not. Reconstructing who wrote what is not possible from the
  audit log alone.
- **`reload-security` is authorized by the same policy it replaces.** A broker-admin can grant
  themselves anything by editing the policy file and reloading it. That is inherent in letting the
  files be reloaded at all, and is why the operation is audited and why `$broker` has to be granted
  by name.
- **A browser that does not send `Sec-Fetch-Site` is not protected from a cross-site write, once a
  password has been typed into its own dialog.** That takes opening an API address in it directly: a
  sign-in to the console is not exposed, because its cookie is worth nothing without a header another
  site cannot add. An old browser never sends `Sec-Fetch-Site`, and a new one does not over plain HTTP
  to another machine. A request without it is let through so that `curl`, the CLI and every script
  keep working.
- **The console shows buttons the policy may refuse.** The API's index reports whether the
  *deployment* offers writes, which is why a read-only endpoint serves the console without any
  buttons at all; it does not report what the *principal* may do. A user holding `browse` and not
  `admin` therefore sees the buttons and is refused when they press one. Whether the policy permits
  something is the policy's answer to give rather than the page's to guess, but it does mean a
  refusal can be the first sign of it.
- **The console polls; the broker does not push.** Five requests every five seconds per open page,
  and nothing tells it that a depth changed in between. A queue drained and refilled inside one
  interval is never seen.
- **Dead letters are sent back by the queue, not by the message.** `--max` takes the ones at the front,
  and there is no choosing by id or by a selector. And no queue says that it is somebody's dead letter
  queue, so the console offers its button on the ones whose names look like it; the tool takes any.
- **The queue depth limit is one number for the whole broker.** There is no per-queue limit, so a
  broker carrying one queue that should hold ten messages and one that should hold ten million has to
  be given the larger. A per-queue limit belongs in the queue's definition, which makes it a log
  record and a wire field, and that is a format change worth making once, with whatever else a queue
  definition turns out to need.
- **The depth limit counts messages, not bytes.** A queue allowed a thousand messages may hold a
  thousand of sixteen megabytes each. On a persistent queue the disk floor is what catches that; on a
  non-persistent one nothing does, and the heap is the limit it finds.
- **Transactions can together take a queue past its limit.** A put inside a transaction is checked
  against what the queue holds and what that transaction has already put, not against what other open
  transactions intend, and a commit is never refused. Several transactions filling the same queue at
  once can therefore each be within the limit and jointly over it, by at most what they had open.
  The limit bounds growth; it is not an exact capacity.
- **A subscription nobody drains is bounded only by the disk floor.** A publication is not refused
  for depth — see [Queue depth](#queue-depth) for why — so an abandoned durable subscription grows
  until the broker stops accepting new messages from everybody. `relaymq_queue_depth` on a
  `RelayMQ.SUB.*` queue is the thing to alert on, and `unsubscribe` is the remedy.
- **The disk floor is a reserve, not an account.** Between its once-a-second readings the broker
  subtracts the bodies it has accepted and nothing else — not a record's headers or properties, and
  not anything another process writes to the same volume. It refuses close to the floor rather than
  exactly at it, which is why the floor should be generous. A replica applies what its leader sends
  without consulting its own floor, so a follower on a smaller disk than its leader can still fill it.
- **The connection limit counts clients, not sockets.** A connection is counted when it says who it
  is. One that connects and says nothing holds a file descriptor and no place, so the limit bounds
  careless applications and is not a defence against somebody opening sockets on purpose; that
  belongs to a firewall or a proxy in front of the broker.
- **The limits are not in `relaymq-admin info`.** They are printed when the broker starts and
  exported as metrics. Putting them in `BrokerInfo` changes a payload's shape and so the protocol
  version, which was not worth spending on three numbers an operator set themselves.
- **A cluster part way through a change of log format tolerates less than it should.** Once a
  majority has been upgraded, losing one of those can stop writes until the rest are. No release has
  changed the format, and [Upgrading](#a-cluster) says what the first one to do so has to add.
- **A client says which protocol version it agreed, and a broker does not say who is on which.** The
  version is in the log line each session starts with. There is no list of the clients still on an
  old one, which is what somebody about to drop a version would want to see.
- **Going back across a log format change means restoring a copy.** An older release refuses a
  directory a newer one has written to, which is safe and is all it is. There is no tool that
  writes a newer log back out in an older format; it would have to drop exactly the records the
  newer release wrote for a reason.
- **An upgrade has only been tested from one format to the same format.** Format 1 is the only one
  ever released. That a 0.1.0 directory opens is tested against one the 0.1.0 broker wrote; what
  two formats do to each other is tested by having one build stand in for both. The first release
  that changes the format will be the first time two real ones meet.
- **Not independently reviewed.** There is no formal threat model and no third-party assessment. The
  reasoning behind each decision is written down above and in the code so that it can be argued with,
  which is not the same as it having been checked.
- **A message over the limits that 0.1.x accepted is still in the way after an upgrade.** The limits are
  applied where a message arrives, and one already stored is served as it was. A native or JMS consumer
  that is sent one loses its connection, and is sent it again until it is dead-lettered, a hundred
  times by default; and a replica that has yet to copy one longer than a frame waits at it until it
  is gone. An AMQP consumer can read it. Only an AMQP sender could store a body that large, and
  properties beside a body of nearly 16 MiB are the other way to have one.
- **A Java client's request retried from inside the failure of another may be refused at once.** When a
  connection drops, what was waiting is failed a moment before the reconnecting starts, and a call
  made in that moment is told that nobody is trying. The client does reconnect, and a call made
  after that waits for it.
- A JMS queue must be defined before it can be used; the JMS API cannot create one.
- A JMS consumer sees a message redelivered if it holds it past the queue's visibility timeout. The
  provider cannot extend a lease, because the protocol has no command to extend one.
- **To the broker, one native session is one consumer, and so is one AMQP link.** A message that comes
  back to the same one after its lease ran out is settled by whichever answer comes first. The JMS
  sessions of one connection share a native session, so one of them can settle a message that has since
  gone to another of them. A native settlement names a message and not a delivery, and telling them apart
  would take a new protocol version.
- **A lease can run out after the acknowledgement and before the commit.** If a message acknowledged in
  time in a transaction has gone to another consumer by the time it commits, the commit still removes it,
  and the work on it is done twice. Preparing the transaction is refused instead.
- `Connection.stop()` does not wait for a listener already inside `onMessage` to return before it
  reports the connection stopped.
- `Connection.close()` waits about six seconds for each busy listener and then ends the connection,
  and the broker gives back whatever was still being worked on. Closing only the session leaves it
  with the listener, and so does a listener that closes its own connection.
- The provider has not been run against the Jakarta Messaging TCK; the suites here are our own.
- A JMS session does not survive a failover. The connection finds the new leader by itself, given
  [every broker's address](#following-the-leader), and what was not acknowledged or committed by
  then is delivered again.

## Licence

RelayMQ is proprietary software: copyright © 2026 pratapdalai, all rights reserved. Using, copying,
modifying or distributing it needs a written licence agreement; the terms are in [LICENSE](LICENSE).
The distribution also carries Netty and the Jakarta Messaging API, each under its own licence, as
listed in `THIRD-PARTY-NOTICES.txt`.
