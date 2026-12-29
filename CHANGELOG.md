# Changelog

What changed in each release of RelayMQ, for somebody deciding whether to take it. The reasoning
behind each piece is in the [README](README.md); this file says what a release contains and what
moving to it costs.

Versions follow `MAJOR.MINOR.PATCH`. Until 1.0.0 the log format and the wire protocol may change
between minor versions, and when either does the entry here says so. They cost different things:

- **The log format.** A release reads the data directory any earlier release left, back to 0.1.0,
  as it stands. Upgrading across a format change is replacing the release and starting it. Going
  back across one means restoring a copy of the directory taken beforehand.
- **The wire protocol.** A client and a broker, and two brokers in a cluster, must be the same
  version. A release that changes it is taken by all of them together.

Both are versioned, so the result of a mismatch is a refusal with a reason — a broker that will not
open a data directory newer than itself, a handshake answered `UNSUPPORTED_VERSION` — and never a
broker that reads one release's bytes as another's.

## [Unreleased]

### Added

- **Upgrading in place.** A release now opens the data directory an earlier release left, back to
  0.1.0, with no migration step: stop the broker, replace the release, start it on the same
  directory. An older log is read where it lies and is never rewritten; the newer release's own
  records go into new segments beside it. The procedure, for one broker and for a cluster, is
  under [Upgrading](README.md#upgrading) in the README.

### Security

- **An AMQP peer that left the login out was given a session.** It could not read or write a queue,
  but it took a place in the connection count and could tell from the answers which queues exist.
  Anything before the login is complete now ends the connection.
- **One AMQP connection could try many passwords.** A client that wrote its logins without waiting
  for answers had every one of them checked, although the connection was closed after the first
  refusal. The first refusal is now the last thing that connection gets.

### Changed

- **A data directory written by a newer release is refused as that, not as corruption.** An older
  release pointed at one stops before replaying any of it, names the log format it found and the ones
  it reads, and says to start the release that wrote it. The directory is left exactly as it was.
  The same condition used to be reported with the wording of a damaged log.
- **A replica behind a leader on a newer release says so.** It refuses a batch holding a record it
  cannot read without writing any of the batch, and logs that upgrading it is the fix, where it
  used to log that it could not make the records durable.
- **A log record with bytes after its last field is refused.** It was read as far as the fields the
  broker knew and the rest ignored, which is how an older release would have dropped, without a
  word, whatever a newer one had added. No release has written such a record.

### Compatibility

- Wire protocol version **12** and log segment format **1**, both unchanged: interchangeable with
  0.1.0 and 0.1.1 in both directions, data directories, clients and replicas alike.
- From here on a release that changes the log format reads the older one in place. Going **back**
  across such a release means restoring a copy of the data directory taken before it; an older
  release refuses a directory a newer format has been written into.
- A client and a broker, and two brokers in a cluster, must still be the same protocol version. A
  release that changes it has to be taken by clients and brokers together.

## [0.1.1] - 2026-12-28

One fix, found by the build that followed 0.1.0. Nothing else in the broker changed.

### Fixed

- **An AMQP client refused with an error is now told why, every time.** The broker closed the socket
  as soon as it had written its `close`. A client that had already sent its next frame could have
  that turned into a connection reset, and on Windows the reset discarded the `close` before the
  client read it: a client refused for `--max-connections` saw "connection aborted" instead of
  `amqp:resource-limit-exceeded`. The broker now keeps reading until the client's own `close`
  arrives, or the client hangs up, or five seconds pass. The refusal itself was never in doubt, and
  no message was affected.

### Compatibility

- A drop-in replacement for 0.1.0: the same wire protocol version (**12**) and log segment format
  (**1**). A 0.1.0 data directory opens unchanged, and 0.1.0 clients and brokers work with 0.1.1
  ones, replicas included.

## [0.1.0] - 2026-12-28

The first release. Everything below is new, in the sense that nothing was released before it.

### What is in it

- **A durable queue manager.** A persistent message that `put` returned normally for is on stable
  storage and survives `kill -9` and power loss. Delivery is at least once, under a lease; a message
  that keeps failing is moved to a dead letter queue. Transactions are atomic across a crash.
- **Topics and publish/subscribe**, with wildcard filters and durable subscriptions. A subscription
  is a queue, so it has every guarantee a queue has.
- **Message selectors**, evaluated by the broker against typed properties.
- **Two-phase commit.** A prepared branch survives disconnection, restart and promotion until a
  commit or rollback names it. Over the native protocol, the administration API and the CLI; not
  yet through JMS `XAResource` or AMQP.
- **Three ways in:** a native binary protocol with a Java client, a Jakarta Messaging 3.1 provider,
  and an AMQP 1.0 listener tested against Apache Qpid JMS, with transactions and link recovery.
- **Security:** TLS, password authentication, and allow-only authorization per queue. The broker
  refuses to listen beyond loopback without a user file and a policy.
- **Replication and failover.** A cluster elects its leader by consensus, acknowledges a write once a
  majority holds it, changes its own membership while serving, and reseeds a replica that has fallen
  behind a pruned log.
- **Operations:** the `relaymq-admin` CLI, a JSON administration API and a browser console, a
  Prometheus endpoint, log pruning, and limits on queue depth, free disk and connections.
- **A distribution:** `relaymq-0.1.0.zip` and `.tar.gz`, each holding start scripts for a POSIX shell
  and Windows, every jar, and the licences. It needs Java 21 and nothing else.

### Compatibility

- Wire protocol version **12**. A client and a broker must be the same protocol version.
- Log segment format version **1**.
- Runs on Java 21. Built and tested on Linux and Windows.
- There is **no upgrade path yet**. A later 0.x release that changes the log format will not open a
  0.1.0 data directory; drain the queues before moving, or stay on 0.1.x.

### Known limits

The complete list, with the reasoning, is under
[Known limits](README.md#known-limits) in the README. The ones most likely to matter:

- JMS: no `XAResource`, `QueueBrowser`, `MapMessage`, `StreamMessage`, `ObjectMessage`, temporary
  destinations or `JMSContext`. The provider has not been run against the Jakarta Messaging TCK.
- The native protocol has a Java client only. Other languages use AMQP 1.0.
- The queue depth limit is one number for the whole broker, and counts messages, not bytes.
- Configuration is by command-line flag; there is no configuration file.
- The software has not been independently security-reviewed.
