# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

RelayMQ is a durable, transactional message broker in Java 21: a write-ahead-logged core, a native
binary protocol and an AMQP 1.0 listener over Netty, a Java client, a Jakarta Messaging 3.1
provider, single-leader replication with consensus-based failover, and an HTTP admin API and
console. Released as 0.x: formats may still change between minor versions — deliberately, with a
version bump and an entry in `CHANGELOG.md`.

## Toolchain and commands

JDK 21 and Maven 3.9+. `mvn` and `java` are **not** on `PATH` in a tool shell here. In Git Bash,
source the untracked, machine-specific helper first, in the same command:

```bash
. ./env.sh && mvn test                 # all 2,279 tests, about 6 minutes; most of it is relaymq-server
. ./env.sh && mvn -pl relaymq-core test    # one module that has no upstream changes to pick up

# One class, or one method, in a module that depends on others. -am builds the upstream modules
# from source; without it they come from ~/.m2 and may be stale.
mvn -pl relaymq-server -am test -Dtest=SessionTest -Dsurefire.failIfNoSpecifiedTests=false
mvn -pl relaymq-server -am test -Dtest='SessionTest#methodName' -Dsurefire.failIfNoSpecifiedTests=false
```

- Several classes are separated by **commas**: `-Dtest=A,B`. A `+` matches nothing, and with
  `failIfNoSpecifiedTests=false` that is a green build which ran no tests.
- An exit status of 0 does not mean tests ran. Look for `Tests run:` in the output, and use
  `clean test` when a result has to be trusted (`-o test` on its own can print "Nothing to compile"
  and run the previous build).
- `-Dtest` applies to every module `-am` pulls in, so a matching class upstream runs too.
- There is no linter or formatter. CI is `.github/workflows/ci.yml`: `mvn clean verify` on Linux and
  Windows, then `.github/scripts/smoke-test.sh <archive>`, which unpacks a built distribution and
  runs it through a hard kill and a restart. Run that script locally after touching `relaymq-dist`,
  the launcher or the CLI; `mvn test` cannot see a broken start script. On Linux it then runs
  `.github/scripts/interop-test.sh <archive>`: this build against the last published release, as
  client, as broker, and replacing it a broker at a time in a cluster under load. Run that one after
  touching the wire protocol, the handshake or replication. It takes about four minutes; give it
  `operations` for the half that takes one.

### Running things

`mvn package` builds the distribution: `relaymq-dist/target/relaymq-<version>.zip` and `.tar.gz`,
holding `bin/` scripts and every jar in `lib/`. Nothing is shaded. Unpack one and run the scripts;
they need `JAVA_HOME` set or `java` on `PATH`.

```bash
. ./env.sh && mvn -q clean package -DskipTests
tar -xzf relaymq-dist/target/relaymq-*.tar.gz -C <somewhere outside the repo>
<somewhere>/relaymq-*/bin/relaymq --data ./relaymq-data --port 7999 --amqp-port off
```

- `bin/relaymq` — the broker, `com.relaymq.server.Launcher`. `--help` lists every flag. The flags are
  read by `BrokerOptions`, for the command line and for the file `--config` names alike; a new one goes
  in its lists, in `set` and in `--help`, and `BrokerOptionsTest` fails if one is missing. It refuses
  to bind beyond loopback without `--users` and `--policy`.
- `bin/relaymq-admin` — the administration CLI, `com.relaymq.client.admin.AdminCli`.
- `bin/relaymq-passwd` — writes a user-file line, `com.relaymq.server.security.PasswordTool`.
- Each has a `.cmd` twin. The scripts live in `relaymq-dist/src/main/dist/bin`; `relaymq-dist` has
  only those, the service files, the third-party licence texts and the assembly descriptor.
- `service/` — `install.sh` and a unit for systemd, `install.ps1` and `RelayMqService.cs` for Windows
  (compiled on the customer's machine by the .NET Framework's compiler: C# 5, no newer syntax), a
  Dockerfile. CI installs each for real with `.github/scripts/service-test.sh` and `.ps1`, which are for
  a machine that is thrown away: do not run them on your own.
- Use `clean package` after changing a pom: the jar plugin does not rebuild a jar whose classes are
  unchanged, so a manifest change (which is where the broker's reported version comes from) is
  silently left out. `-pl relaymq-dist` without `-am` packages whatever jars are in `~/.m2`.
- RelayMQ is proprietary (`LICENSE`). A new bundled dependency needs an entry in
  `relaymq-dist/src/main/dist/THIRD-PARTY-NOTICES.txt`.
- Benchmarks are `main` classes in the *test* trees (`...server.bench.Throughput`,
  `...server.bench.AmqpThroughput`, `...client.bench.WireThroughput`), so `mvn test` compiles them
  and never runs them.

### Releases

A release is a pushed tag `vX.Y.Z`; `.github/workflows/release.yml` builds, tests, smoke-tests and
publishes it, and refuses if the tag and the poms disagree, the version is a snapshot, or
`CHANGELOG.md` has no section for it. The procedure is in the README under *Releasing*. `master`
carries a `-SNAPSHOT` version except while a release is being cut; set versions with
`mvn versions:set -DnewVersion=... -DgenerateBackupPoms=false`, never by editing one pom. Anything a
user of the broker would notice goes under `[Unreleased]` in `CHANGELOG.md` in the same commit.

## The README is the design record

`README.md` is over 4,000 lines: the reasoning behind every subsystem, each bug found and what
finding it changed, and the measurements. Do not read it whole. `grep -n '^#' README.md` and read
the section for the area being changed, before changing it — much of the code is the way it is
because of a failure written up there.

Every milestone commit updates it: the section for the feature, the test count (under *Building* and
again under *Tests*), the milestone number in the introduction, the protocol version where that moved, and
*Roadmap* / *Known limits*.

## Architecture

Seven code modules, and `relaymq-dist`, which only packages them. Dependencies run one way:

```
relaymq-api        value types every layer shares: PropertyValue, the selector parser and
                   evaluator, topic filters, Xid, a small JSON writer. No dependencies.
relaymq-core       api.        WriteAheadLog, MessageQueue, TransactionManager, QueueManager,
                               and the consensus state that has to be durable. No network.
relaymq-protocol   api, netty-buffer.   Native wire format: Command / Response / FrameCodec.
relaymq-amqp       netty-buffer only.   AMQP 1.0 types, framing, performatives, message sections.
relaymq-server     core, protocol, amqp.   Listeners, sessions, security, replication, admin, metrics.
relaymq-client     api, protocol.       RelayMqClient, ClientTransaction, AdminCli.
relaymq-jms        api, client.         Jakarta Messaging mapped onto the client.
```

The two protocol modules are codecs and nothing else; neither knows the broker exists. The only
runtime dependencies in the whole build are Netty and the Jakarta JMS API.

### The core, and the invariant everything rests on

`QueueManager` (`relaymq-core`) is the entire durable state machine, behind **one lock**.
**Everything durable is written and forced before it is visible**: memory is never ahead of disk.
A durable write is three steps:

1. **Log** the record, holding the lock.
2. **Force** it, holding nothing. One `fsync` covers every record written meanwhile (group commit).
3. **Apply** it to the queue, holding the lock again.

What follows from that, and has to be preserved by any change to the write path:

- **An apply does exactly what replay does for the same record.** Recovery is a pure function of
  the log; live state and recovered state must agree. A new `LogRecord` needs both halves.
- **Records apply out of log order.** That is safe for messages because delivery order is
  `(priority, enqueueTime, id)`. Operations that clear state wholesale — purge, delete, close —
  first wait for every logged record to be applied.
- **Leases are not logged.** A message in flight at a crash returns to the ready set.
- **A persistent body lives in the log, not the heap.** A queue entry carries a `Location`;
  `BodyCache` is an accelerator and correctness never depends on it.
- A torn final frame is truncated on recovery; corruption with valid records after it stops the
  broker.
- **The first write or force that fails is the log's last** (`WriteAheadLog.failure`). It has left a
  gap that recovery cuts the log at, so anything written after it would be acknowledged and lost.
  The launcher then exits with status 3. A new path to the disk goes through `failed(e)` too.
  What a failed `fsync` leaves can be read and yet be lost at a power cut, so the log is cut back to
  `forcedBefore` as it closes, and recovery writes the last segment again before calling it durable.
- **Limits are checked where a client's message is accepted and nowhere else** (`beginPut`,
  `beginPublish`): queue depth, and free disk for a write that carries a body. An apply, replay, a
  redelivery, a dead-lettering, a commit and a replicated record never consult them — each is a
  message already accepted, and refusing it would lose it. `requeue` alone does, because what it refuses
  stays on the dead letter queue. A refusal is a `ResourceLimitException`,
  which both listeners map to their own "come back later" (`QUEUE_FULL` / `STORAGE_LOW`,
  `amqp:resource-limit-exceeded`) before the general `IllegalStateException` case.

### Threads: nothing in the broker waits by blocking

`RelayMqServer` runs acceptors, I/O threads, a broker pool, a separate AMQP pool, and two apply
threads. Each connection is pinned to one broker (or AMQP) thread for its lifetime, so a request
that blocks stalls every other connection on that thread.

- Every wait is a registered continuation: a long-polling `Get`, a replica's parked fetch, and the
  force behind a put, ack, nack, commit or rollback. `CommandDispatcher` owns that asynchrony so
  that `CommandHandler` stays a plain command-in, response-out function, testable without a socket.
- Applies run on their own pool, never the broker pool: purge, delete and close block a broker
  thread waiting for applies, so an apply queued behind one would deadlock. An AMQP connection runs
  its applies inline, which is only safe because the AMQP pool is separate.
- These bugs show up as hangs with no stack trace, and `@Timeout` cannot break them, because the
  log's waits swallow interrupts on purpose. `AppliesAreNotStarvedTest` and
  `ReplicationIntegrationTest` (a leader with a single broker thread) are the regressions.
- Nothing interrupts a thread that may be at a file: a `FileChannel` closes for good. The one interrupt
  is in `HttpWorkers`, which runs the admin and metrics ports and cuts off callers who never finish. A
  handler there calls `answering()` before it touches the broker and `sending()` after.

A client is told yes only when the replicas a leader has to wait for have the write. Every listener asks
`WriteConcern` for that, and so does the list of prepared transactions, which a transaction manager decides
by. The registry it asks is given the membership under the queue manager's lock, before the broker leads.

### One gate

Both listeners, the HTTP admin API and the replication link reach the queue manager through the
same `SecurityConfig.authenticate` + `AccessPolicy` check, and native commands, admin routes and the
console all go through `CommandHandler`. An admin route builds the same `Command` the wire protocol
would and hands it over; it does not call `QueueManager`. A new administrative action is a `Command`,
never a second path — a path that bypassed the dispatcher has already been a security bug here.

Never call `authenticator().authenticate` from a listener: `SecurityConfig.authenticate` is what counts
wrong passwords (`LoginLimit`), over all the ports together. Anything that remembers a proved password
hands its memory to that call, to be asked inside the attempt, and never looks first.

What encrypts a new connection comes from `ServedTls`, on every port, and is asked for again at each one:
the certificate is replaced while the broker runs, so nothing may hold on to a context it was given.

The console signs a person in through that same check and then holds a cookie (`ConsoleSessions`). A
request with the `X-RelayMQ-Console` header is identified by the cookie alone, and one without it by
`Authorization` alone; mixing the two breaks signing out or the defence against another site.

Text a caller chose (a user, a queue, a client id, an exception's message) goes into an `Audit` line
through `LogText.value`, or through `LogText.text` as the last thing on it. The ordinary log is cleaned
by `OneLineFormatter`, which only `Launcher` installs.

Policy is allow-only, with no deny rules and no ordering. Broker-wide rights are granted against
the reserved target `$broker`. Authorization is checked before a queue is looked up, and refusals
are worded so they cannot be used to probe for queues, transactions or other consumers' leases. An
AMQP container id and link name are whatever the client says: anything found again by them (a
subscription, a held delivery) has to be checked for what it is, not for what the attach asked for.

Properties the broker writes for itself to act on (`RELAYMQ_SourceQueue`, which says where a requeue
delivers) are dropped from what a client sends, in `PutOptions`. A dead-lettered message brings its counts
with it, so limits are compared with what happened on this queue (`QueueManager.returnedTooOften`).

A subscription is authorized by its topic, never by its queue's name alone: `AccessPolicy.lacksOnTopics` for
a filter, which may take in a topic the rule does not cover (`orders/#` includes `orders`), and
`CommandHandler.lacksOnQueue` for a queue that may be a subscription's. One the caller may not have is
answered for exactly as one that is not there, and the audit log has the difference. When a subscription
ends its topic is gone, so its queue must not be found by name after that (`QueueManager.retired`).

### Things built on top of queues

- **A topic subscription is a queue** (`RelayMQ.SUB.*`), so it inherits every queue guarantee. A
  publication is one log record whatever its fan-out, and selectors are applied at fan-out.
- **Selectors** are parsed and evaluated in `relaymq-api`, by the broker, against typed properties.
- **AMQP** (`server.amqp.AmqpConnection`) maps sessions, links, credit, outcomes and coordinator
  transactions onto the same core operations; `AmqpMessageMapping` projects messages both ways.
  A `close` the broker starts is not followed by closing the socket: `closeWithError` waits for the
  peer's `close` (`Output.closeOncePeerHasClosed`, five seconds), because closing over unread
  frames is a reset that can cost the client the reason.
- **Replication** ships the log itself: a follower fetches records and its log is byte-identical to
  the leader's. A fetch reads and forces holding no lock, so it checks afterwards that the log was not
  cut back (`WriteAheadLog.truncations`) and that the broker still leads the same epoch. It starts
  from `RecordIndex`, which has to be exactly right: a replica numbers records by counting.
  `ConsensusNode` (server) elects by epoch over durable `ConsensusState` (core); membership changes by
  joint consensus; a replica behind a pruned log is reseeded.
- **Two-phase commit**: a prepared transaction survives disconnects, restarts and promotions, and
  only a commit or rollback naming its `Xid` ends it.

### Formats are contracts

- `Protocol.VERSION` is bumped whenever any payload changes shape, not only when a command is added.
  Its javadoc carries the history; add to it. Two ends use the highest version both speak
  (`OLDEST_VERSION` to `VERSION`), agreed in the `Connect`, so a changed payload is written by
  `FrameCodec` in the shape of the connection's version, and a new field is read with a default
  where the version has none. `Connect`, `Connected` and `Error` never change shape: they are read
  before a version is agreed.
- `RecordCodec` discriminators and `PropertyType` codes are the on-disk format and are never
  renumbered or reused.
- **A newer build reads every older data directory in place; nothing is migrated.** That holds only
  while record changes stay additive: a field is appended to the end of a record and read with a
  default where an older record stops (`readTrailingInt`), and a record whose shape must change any
  other way becomes a new discriminator, with the old one decoded for ever. One decoder, no table.
- **`LogSegment.FORMAT_VERSION` is raised for any change to what is written under the data
  directory**, including an appended field an older build could parse — that build would read the
  record short and say nothing. The version is what makes it refuse instead. A segment written by
  an older build is never appended to (`WriteAheadLog.startNewSegmentIfNeeded`), so a header says
  what its newest record may contain. A leader sends nothing to a replica that reads an older format
  than it writes (`LogFormatInterlockTest`). The first bump has a condition to meet, in the README
  under *Upgrading*.
- `ReleasedFormatTest` fails a change to any record's encoding that does not raise the version. Do
  not "fix" it by regenerating a fixture: the files under `relaymq-core/src/test/resources/released`
  and `relaymq-protocol/src/test/resources/released`, and
  `relaymq-client/src/test/resources/golden`, were written by published releases and are never
  rewritten by a later build. A release that changes the format gets fixtures of its own, written by
  its archive after it is published; `ReleasedRecords` and `ReleasedDirectory` carry the commands.
- `Command`, `Response`, `LogRecord` and `PropertyValue` are sealed interfaces of records, so adding
  a case surfaces every switch that has to handle it. A new `LogRecord` also goes at the end of
  `ReleasedRecords.all()`.

## Tests

- Every suite above `relaymq-core` runs a **real broker on a real socket** in a `@TempDir`, not a
  stub (`BrokerTestBase`, `JmsTestBase`, the server tests' `TestClient`). The server's test-jar
  shares `TestCertificates` with the client and JMS modules; certificates are generated per run and
  none is committed.
- Time is injected (`MutableClock`, `TestClock`); drive expiry with the clock rather than sleeping.
- A test must not depend on how fast the disk is. To assert that writes share a force, park the
  committer and expect an exact count: `HeldCommitter` in the core tests wraps the test's executor
  (two forces), the one in the server test-jar makes a holding write of its own (one force), and
  `PipelineAtTheDisk` does it for commands pipelined down a socket. "Fewer forces than writes" from
  one thread fails on a machine whose fsync is faster than the loop, which CI's Linux runners are.
  Neither holds a blocking `QueueManager.put`, which forces on its caller's thread.
- A test that must know a broker's port before starting it (a cluster, a restart on the same port)
  takes it from `TestPorts.next()` (server test-jar). Never bind port 0, read the number and bind
  it again later: the system hands that number to the next AMQP listener or outbound connection,
  and the test fails with "Address already in use" one build in dozens.
- What no broker built from this tree will do (lead an epoch that is over, answer in another
  version, say nothing) is played by `ScriptedBroker` (server test-jar). What a broker logs is read
  with `LogLines`, and a build that writes a later log format is `LaterLogFormat`.
- Interoperability is tested against Apache Qpid JMS, a client this project did not write.
- Compatibility across releases is tested against bytes a released broker wrote, for the same
  reason: a round trip through one build's encoder and decoder passes when both are wrong together.
  `UpgradeFromReleaseTest` starts this build on a data directory the 0.1.0 broker left. `*.seg` is
  git-ignored except under `src/test/resources/golden`; a new fixture elsewhere will not be
  committed and nothing local will notice.
- The whole suite runs in **one JVM**, and the cluster tests measure wall-clock election timeouts.
  A fixture that starts a broker per test can make `ClusterElectionTest` or `ClusterMembershipTest`
  fail without touching them. Share a broker between tests that only read, and treat a timeout in
  an untouched cluster test as a load problem to investigate, not as known flakiness.
- Each milestone is mutation-tested, with a loop that is not kept in the repository: change one line, `clean test` the suites that
  should care, confirm `Tests run:` appears, restore the line. A test that reaches the right answer
  without reaching the changed line is the usual gap.

## Commits

The subject says what the broker now does, or stops doing, for whoever uses it — "Stop a follower
believing in a leader it cannot reach" — not which classes changed. The body is prose: the
reasoning, what was tried and failed, what testing turned up, and the test and mutation counts for
a milestone. Lines wrap at about 72 characters.
