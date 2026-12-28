# Changelog

What changed in each release of RelayMQ, for somebody deciding whether to take it. The reasoning
behind each piece is in the [README](README.md); this file says what a release contains and what
moving to it costs.

Versions follow `MAJOR.MINOR.PATCH`. **Until 1.0.0 there is no compatibility promise between minor
versions**: the log format and the wire protocol may change from 0.1 to 0.2, and when they do the
entry here says so. Formats are versioned, so the result of a mismatch is a refusal with a reason —
a broker that will not open a data directory it cannot read, a handshake answered
`UNSUPPORTED_VERSION` — and never a broker that reads old bytes as new ones.

## [Unreleased]

Nothing yet.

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
