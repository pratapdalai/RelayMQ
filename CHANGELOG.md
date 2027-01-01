# Changelog

What changed in each release of RelayMQ, for somebody deciding whether to take it. The reasoning
behind each piece is in the [README](README.md); this file says what a release contains and what
moving to it costs.

Versions follow `MAJOR.MINOR.PATCH`. Until 1.0.0 the log format and the wire protocol may change
between minor versions, and when either does the entry here says so. They cost different things:

- **The log format.** A release reads the data directory any earlier release left, back to 0.1.0,
  as it stands. Upgrading across a format change is replacing the release and starting it. Going
  back across one means restoring a copy of the directory taken beforehand.
- **The wire protocol.** Each release speaks a range of versions, and the two ends of a connection
  use the highest both know. Clients and brokers may be upgraded in any order, one at a time, for as
  long as their ranges meet; an entry that drops an older version says so.

Both are versioned, so the result of a mismatch is a refusal with a reason — a broker that will not
open a data directory newer than itself, a handshake answered `UNSUPPORTED_VERSION` — and never a
broker that reads one release's bytes as another's.

## [Unreleased]

### Added

- **Settings can be kept in a file**, with `--config FILE`: `key = value`, the keys being the flags without
  their dashes. The command line wins over the file.
- **`--check`** reads the settings and the files they name, says what the broker would start with, and
  stops, without touching the data directory or a port.
- **Service files**, in `service/`: an installer for systemd and one for Windows, and a Dockerfile. The
  broker runs as a user of its own, starts with the machine and is started again when it fails, but not when
  it has refused its settings. (In a container Docker decides that, and does try again.)
- **`--tls-key-password-file`** and **`--replica-password-file`** read a password from the first line of a
  file, so that it need not be on a command line or typed at each start.
- **A certificate can be renewed without a restart.** Put the new files where the old ones are: the broker
  notices within about ten seconds and presents the new certificate to every connection made after that, on
  every port, the console's included. Open connections are kept. Files that cannot be used, or a
  certificate that has expired, leave the old one in use and a warning in the log. `reload-security` now
  reads the certificate again too, and says why if it cannot be used. In the last two weeks of a certificate
  that nobody has renewed the log says so once a day.
- **Dead letters can be sent back** to the queues they came from, once what made them fail has been put
  right: `relaymq-admin requeue NAME`, a button in the console, `RelayMqClient.requeue`, or
  `POST /api/v1/queues/{name}/requeue`. `--to QUEUE` sends them somewhere else and `--max N` only some.
  A message is never on both queues or on neither, whatever happens meanwhile, and starts again with no
  failures against it. It takes `admin` on the dead letter queue and `put` on the queues they go to. The client
  and the tool need a broker of this release for it, and say so if they have an older one.

### Changed

- A flag that is given something it cannot use says which flag it is and what it takes. `--port abc` used
  to be answered with `For input string: "abc"`.
- A setting that does nothing without another is refused where that is missing: `--tls-client-certificates`,
  `--tls-client-ca` and a key's password without `--tls-cert`, and any replication option without `--role` or
  `--peer`. A broker told to require client certificates used to start unencrypted if it had none of its own.
- A broker that cannot have its address or port exits with status 1, and no longer with 2, because trying
  again may help.
- The wire protocol is version 14, for the new command. Nothing else in it changed: versions 12 and 13 are
  still spoken, so clients and brokers may be upgraded in any order.

## [0.3.5] - 2027-01-01

Take this one. A broker that has a message on its dead letter queue may not start again after its log has been
pruned, and messages could be lost from that queue by looking at them; both are in every release up to 0.3.4.
Take it soon if you run a cluster with AMQP clients or with distributed transactions, whose writes were
confirmed before the replicas had them, or if you use the console with queue names that contain `+` or `%`.

Neither the log format (1) nor the wire protocol (13, and 12 as well) has changed since 0.2.0. Upgrading is
replacing the release and starting it, once you have looked at what follows.

### Before upgrading

- **In a cluster, or with `--minimum-replicas`, AMQP producers now wait for the replicas**, as the native
  protocol always had its clients do. Each send takes a round trip longer, and is refused with
  `amqp:resource-limit-exceeded` while too few replicas are in contact. Applications that send one message at
  a time and wait for each will notice.
- **A script that calls the admin API** has to write a space in a queue's name as `%20` and not as `+`, and
  gets `503` or `500` in some cases where it got `400`: see below.
- **In JMS**, a send with a `JMSReplyTo` that nobody could reply to is refused, where the reply-to used to be
  dropped, and `Message.acknowledge()` does nothing in the sessions where JMS says so. A `commit()` after the
  connection was lost in a transaction throws `TransactionRolledBackException`.
- **The data directory gains an empty file named `lock`.** Leave it there; it can be copied or restored with
  the rest. This release and an older one are not kept from using one directory at the same time.
- **In a cluster, upgrade the leader last**, as always.

### Added

- **The Java client and the JMS provider follow the leader.** Give a client every broker of a cluster, with
  `ClientConfig.withFailover(host, port)` once for each after the first, or the same on
  `RelayMqConnectionFactory`, and it uses whichever leads. It looks again when the connection drops, when a
  command is answered `NOT_LEADER`, and when the broker has gone silent for three quarters of the request
  timeout, as one does whose machine has lost its power. The command that was refused is still the
  application's to repeat: nothing is sent twice, and transactions and messages from before the move are lost
  with a `SessionLostException`, as after any reconnection. A client given one address stays there, as before,
  and so does `relaymq-admin`. Until now a client whose broker had died or stopped leading stayed with it.
- **A queue can be created over HTTP and in the console.** `PUT /api/v1/queues/{name}` answered `501` until
  now. It takes `persistent`, `maxRedelivery`, `maxAbandoned`, `deadLetterQueue` or `noDeadLetterQueue`, and
  `visibilityTimeoutSeconds` in the query string, all optional, with the defaults `relaymq-admin define` has,
  and answers `201`. A setting that is unknown, repeated or not understood is refused by name, because a queue
  keeps the settings it was created with. The console has a *New queue* button on its Queues page wherever
  writes are allowed.
- **Creating a queue is written to the audit log**, whichever way it was asked for: `operation=define`, with
  the settings it was given.

### Changed

- `ClientConfig` has a tenth component, `failover`. The constructor with nine arguments is still there; code
  that takes a `ClientConfig` apart with a record pattern has to name the new one.
- A broker that stops leading answers a consumer that is waiting for a message with `NOT_LEADER` at once. It
  used to say, up to thirty seconds later, that there was none.
- `RELAYMQ_SourceQueue`, which the broker puts on a dead letter, is dropped from a message that a client sends.
- **What an AMQP client sees when the replicas do not answer within ten seconds.** A transfer is answered
  `modified` with `delivery-failed`: it is on one disk, and may be sent again. With Qpid JMS the send throws a
  `JMSException`. For a commit the coordinator link is detached with an error saying that the outcome is not
  known, and Qpid JMS throws a `JMSException` that is not a `TransactionRolledBackException`; look for what
  the transaction did before doing it again. The same is said when the broker closes the connection for
  another reason while the commit waits. The transaction begun after it on the same session is rolled back,
  and reported so. If the broker stops leading, it closes the connection with `amqp:connection:forced`, and
  what was not answered should be sent again.
- **Rolling back a prepared branch is refused by a leader without its replicas**, as committing one already
  was.
- **The administration API answers `503` for `NOT_REPLICATED`**, where it answered `400`, and may take up to
  ten seconds to commit or roll back a prepared branch.
- **The list of prepared transactions waits for the replicas too**, on the native port, in `relaymq-admin` and
  over HTTP, where a leader has any to wait for. If they are too slow, or too few are in contact, it is
  `NOT_REPLICATED`, and the console says that it is not known which transactions are in doubt. A follower
  lists what it has.
- **An AMQP sender with 1,000 messages unanswered on a link is given no more credit** until one is answered,
  so that a slow replica does not have the broker holding any number of them.
- **The number of replicas a write must reach, in `status` and in the metrics, follows the cluster** as
  brokers are added and removed.

### Fixed

- **A broker with a message on its dead letter queue could refuse to start** once it had pruned old records
  from its log, which it sees to every hour. It said `queue RelayMQ.DEAD.LETTER.QUEUE cannot be its own dead
  letter queue` and stopped. So did a replica that was sent such a log. No message is lost by it: this release starts on that
  data directory as it is. It is in every release up to 0.3.4.
- **A message could be lost from the dead letter queue by looking at it.** One that had got there by being
  delivered 100 times with no answer was deleted the first time somebody took it from there and did not answer
  either, for instance because the connection dropped. So was one that had been rejected, on a dead letter queue
  that you defined yourself, unless that had a dead letter queue of its own. A message now arrives there with
  nothing counted against it, and the dead letter queue that the broker makes for itself never deletes any. This
  is in every release up to 0.3.4.
- **A commit, a rollback or an acknowledgement made while the client was reconnecting is refused with
  `SessionLostException`.** It used to be sent on the new connection, where the broker normally answered
  that it knew no such transaction or lease. A transaction there could have had the same number, and would
  have been committed or rolled back in its place.
- **Two brokers can no longer be started on one data directory.** The second used to run its recovery there
  before it found its port taken, and could cut off a record the first was in the middle of writing. It is now
  refused before it changes anything, says `another broker is using the data directory ...`, and exits with
  status 2. The directory gains an empty file named `lock`, which is not part of the log format and can be
  copied or left behind freely: what counts is the operating system's lock on it, which goes with the process,
  so a broker that was killed leaves nothing to clean up. On a file system that has no locks the broker logs a
  warning and starts. A release before this one takes no lock, so it is neither kept out nor keeps this one out.
- **A very long time to live no longer expires a message at once.** One near the largest number there is, which
  is how some clients say "for ever", wrapped round to a moment in the past: the message was acknowledged and
  then discarded. It now never expires. A visibility timeout that long had the same fault, and its messages were
  handed to a second consumer at the next sweep. In JMS, `getJMSExpiration()` on the message just sent was
  negative.
- **Over AMQP, a time to live of more than about seven weeks is no longer sent as a short one.** The header's
  `ttl` has 32 bits and the rest was cut off, so a receiver could be told that a message good for a year had a
  moment left. Such a message now goes out without a `ttl`; the broker still expires it when its time comes.
- **Two transactions prepared at the same moment under one branch identifier are no longer both told that they
  are prepared.** The second is refused, as it always was when the first had finished. Before, one of the two was
  left holding its messages with no way to commit it or roll it back.
- **A queue whose visibility timeout is under a millisecond no longer keeps the broker from starting.** Such a
  timeout was written to the log as none, and the broker refused that when it read it back. It is now one
  millisecond, and any other part of a millisecond is dropped when the queue is made and not only after a
  restart. Only a program using `relaymq-core` directly could ask for one; clients send whole milliseconds.
- **Purging or deleting a queue in the console could empty another one.** A name in an admin path was decoded
  twice, the second time as a web form, so a purge of `A+B` purged `A B` and one of `50%25` purged `50%`. The
  same went for scripts using the API and for unsubscribing. If you have queues or subscriptions whose names
  contain `+` or `%`, look in the audit log for what a purge or a delete really touched. A path that is not
  percent-encoded UTF-8 is now answered `400`. A script that wrote a space in a name as `+` has to write
  `%20`.
- **A few connections could shut everybody out of the admin and metrics ports.** Four that each sent part of a
  request and stopped held the admin port, and two the metrics port, for as long as they liked and without a
  password; the console did not load and `/healthz` did not answer. Callers like that no longer take the place
  of anybody else, and `/healthz` answers while scrapes are held up by a slow disk.
- **The broker's memory grew with every non-durable subscription it had ever had**, by a small entry for each
  that was kept until it was restarted. The same went for any queue a consumer had once waited on.
- **The admin API blamed the caller when the broker's disk failed.** A purge, a delete or any other change
  that could not be written was answered `400`, as if the request had been wrong. It is answered `500` now,
  still with `STORAGE_FAILURE` in the body.
- **A refusal that came late closed the connection for everybody on it.** A client whose request had timed out
  took the broker's answer, if it was an error such as `NOT_REPLICATED` or `QUEUE_FULL`, for one about the
  connection. Every other request on it failed, its transactions were rolled back and its messages went to
  other consumers. Such an answer is now logged and dropped.
- **A JMS listener in a transacted session received nothing more after a reconnection** that came between two
  messages of one transaction. The session went on with a transaction the broker had rolled back. It now goes
  on in a new one, and the next `commit()` throws `TransactionRolledBackException`, once, with the error code
  `RelayMQ-SESSION-LOST`: what was done before the connection was lost is undone, what was done since is
  rolled back with it, and the messages are delivered again. The `ExceptionListener` is told as well.
  `rollback()` is accepted and starts afresh.
- **A message could stop a JMS listener for good.** One with a `RELAYMQ_Topic` property that names no topic,
  or a blank `JMSReplyTo`, ended the listener's thread with a line in the log and nothing else, so anybody who
  may put to a queue could stop its listeners one after another. Such a message is now delivered, with the
  queue as its destination or without a reply-to. An `Error` thrown by a listener no longer ends its thread
  either, and is passed to the `ExceptionListener`.
- **Closing a JMS session gave a message to another consumer while a listener was still working on it**, if
  the listener took more than about six seconds or closed the session itself. The message now stays with the
  listener and is settled when it returns. While somebody else is closing the session, a listener may still
  acknowledge, send and commit. Closing the *connection* from elsewhere still gives the message back after the
  wait; a listener may close its own, and the connection to the broker then ends when it has returned.
- **`Message.acknowledge()` acknowledged a message in `AUTO_ACKNOWLEDGE` and `DUPS_OK_ACKNOWLEDGE` sessions**,
  where JMS says it is ignored. A listener that called it and then threw lost the message instead of having it
  delivered again.
- **A JMS session kept every message its listener failed on until it was closed**, body and all, once for each
  delivery.
- **A `JMSReplyTo` that names a topic was dropped without a word.** It now arrives as that topic. A client of
  an earlier release finds no reply-to on such a message, as before. A reply-to that is no queue or topic
  RelayMQ could send to, a topic filter with a wildcard among them, is refused with
  `InvalidDestinationException` when the message is sent.
- **After a broker was killed, a message delivered again to another listener of the same JMS session could be
  settled for the wrong one.** The listener that had it first acknowledged the second delivery, or reported
  its own failure against it.
- **An AMQP client is told `accepted` only when the replicas have what it sent.** In a cluster, or with
  `--minimum-replicas`, a transfer, a publication or a commit over AMQP was accepted from the leader's disk
  alone, and was lost if that broker then died. It now waits as a put over the native protocol does. A leader
  that is not in contact with enough replicas refuses it at once with `amqp:resource-limit-exceeded`, and
  rolls back a transaction it is asked to commit. A message sent as settled is promised nothing, as before,
  and is neither held nor refused.
- **A prepared transaction is on the replicas before anybody is told so.** `prepare`, and the commit or
  rollback of a prepared branch, were answered from the leader's disk alone, over the native protocol and over
  HTTP. After a failover the branch could be gone, or in doubt again. A prepare that does not reach the
  replicas in time is answered `NOT_REPLICATED`, and says that the branch stays in doubt until it is committed
  or rolled back by name. Whoever prepared it may repeat that until told that there is no such branch.
- **A cluster that began with one broker waits for a majority once it has more.** A broker that founded a
  cluster of one, or that was started to join a cluster, acknowledged writes from its own disk alone when it
  led, however many brokers there were by then. It waits from its first write as the leader. A broker by
  itself still waits for nobody.
- **Stopping a listener and starting another on the same open `QueueManager` could leave messages held** for
  clients of the first until their leases ran out. It is a case for applications that embed the broker; the
  launcher stops both together and was not affected.

## [0.3.4] - 2026-12-31

Take this one if you run a cluster, if clients connect over AMQP, if a consumer keeps the ids of the
messages it has had so as to recognise one that is delivered twice, or if more than one person or team
shares a broker. Messages could be lost, stored or delivered twice, or delivered with the body of another,
and some rights went further than the policy said or lasted longer. Most of what is below is in every
release up to 0.3.2.

0.3.3 was tagged and never published: a test that depended on timing stopped its build. Everything that
was to be in it is here.

Neither the log format (1) nor the wire protocol (13, and 12 as well) has changed since 0.2.0. Upgrading is
replacing the release and starting it, once you have looked at what follows.

### Before upgrading

Four things that worked before no longer do. The last two apply to a broker without a user file or a policy
as well:

- **A rule for `orders/*` no longer allows a subscription to `orders/#`.** That filter takes in `orders`
  itself, which the rule does not cover. Add a rule for `orders`, or, beside the one there is, one for the
  filter as it is written: `subscriber:orders/#:consume`. The same goes for `browse`, without which the
  subscription is not listed. Until then a subscription that already exists is refused, and somebody who
  tries to unsubscribe it is told there is none; it keeps its messages.
- **`reload-security` disconnects a user whose line in the user file has changed**, and one who is no longer
  in it. An AMQP connection is closed with `amqp:connection:forced`, so a client that reconnects by itself
  does, if its user may still sign in. The user that replicas sign in as is disconnected too. To change its
  password, add a second user to the user file of every broker and reload each, move the replicas to it,
  then remove the first.
- **A wildcard at the start of a filter does not match a topic beginning with `$`.** A subscriber that wants
  those names the first level, as in `$audit/#`, and needs a rule with exactly that text: neither `*` nor
  `$audit/*` covers it.
- **Nothing can be put to a `RelayMQ.SUB.` queue** except by publishing to its topic, and such a queue is
  removed by unsubscribing, not by `delete`. `relaymq-admin` has no command for that. Have a client
  unsubscribe, or use `DELETE /api/v1/subscriptions/{name}` as a user with `consume` on the topic, or the
  console, which needs `browse` as well to show it. The last two need a broker started with `--admin-port`
  and without `--admin-read-only`. A queue that already has one as its dead letter queue goes on using it
  until it is deleted and defined again, with an ordinary dead letter queue. Do that soon, once the queue is
  empty, since `delete` takes its messages with it: if there is no subscription of that name, nobody can
  subscribe under it while the dead letters are there. Drain them and `delete` that queue, which is allowed
  when it is not a subscription's.

And for a cluster, or for going back:

- **In a cluster, upgrade the leader last**, as always. Queues that are not persistent, with what is on
  them, and subscriptions that are not durable, no longer survive another broker leading, as they do not
  survive a restart. Define such a queue again on the broker that leads.
- **AMQP producers that settle in two steps** (`rcv-settle-mode: second`) need care before **going back** to
  0.3.2 or earlier. Have them settle what they have open or close their links, or a delivery resent across
  the change is stored twice. If that was not done, have them attach and close those links before they send
  anything once this release runs again; the README says why, under *Going back*.

### Fixed

- **A consumer that was too late could settle a message that had gone to somebody else.** A lease runs
  out, or a link closes, and the message is given to the next consumer; what the first one then said
  about it was applied to the second one's delivery. An acknowledgement removed a message somebody was
  still working on, and it was lost if they then failed. A rejection, a release or a rollback gave it to
  a third, and could take it out of a transaction that had been prepared. It took two consumers and a
  lease that ran out, over either protocol, in every release up to 0.3.2. A late answer now changes
  nothing. A native client is told `LEASE_LAPSED`, as before when its message was gone, and an AMQP client
  `released` in place of what it said. A transaction that acknowledged such a message cannot be prepared,
  and over AMQP it is rolled back at its commit.
- **A right that was taken away could still be used over AMQP.** `reload-security` reached native clients
  at their next request, and an AMQP client only when it next attached a link, which can be never. A
  link is now checked at every message and settlement, and closed with `amqp:unauthorized-access` once
  the right is gone. The rest of its connection stays. If somebody was removed from the policy file
  under an earlier release while connected over AMQP, upgrading or restarting the broker is what ends it.
- **A replica restarted in the middle of a transaction lost what was in it.** It dropped what it had of
  a transaction that was still open, or prepared, as only a leader may, so when the leader committed it
  the messages were in the replica's log and not on its queues. Were it elected they would not be
  delivered until it was next restarted, and by then the log might have been pruned of them. The same
  went for a replica that had to repair its log, and for a transaction prepared by a broker that has
  since stepped down. Restarting each replica under this release, which upgrading does, puts right what
  its log still has.
- **After a failover a message could be delivered with the body of another.** In a cluster, a broker that
  stopped leading while it held messages nobody else had gave those up, as it must, and kept their
  bodies in its cache under ids that the next leader then gave to other messages. If it was elected
  again before one of those was consumed, and its body was still in the cache, the consumer got the old
  one. Every release up to 0.3.2 has this. Restarting a broker empties its cache.
- **A broker that led, followed and led again could lose a message, or refuse to lead.** It kept what it
  had in memory and in no log, under ids and numbers the next leader was giving out again. Consuming a
  message from a non-persistent queue could then let a prune delete a persistent one that nobody had
  received. Publications that matched a subscription it should have forgotten failed. A transaction it
  had prepared with nothing in it stopped it from taking over. It now forgets all that when it first hears
  from another leader, by reading its own log again: **queues that are not persistent, with what is on them, and
  subscriptions that are not durable, do not survive another broker leading**, as they do not survive a
  restart. A broker
  that is elected again with nobody in between keeps them. On a large log the reading takes as long as it
  does at startup. AMQP connections still open to such a broker are closed, with the leader's name in the
  reason. An AMQP consumer that was only waiting used not to be told that it was waiting in the wrong place.
- **Message ids started again from 1** when a broker was restarted after a prune that found its queues empty.
  A consumer that keeps the ids it has seen, to recognise a message that is delivered twice, could take a
  new one for one it had already dealt with. A prune now keeps how far they have got. If a broker has been
  through this already, its next ids may still be ones that it gave out before.
- **A message on its way back to a queue could be accepted in a transaction that then lost it.** A client
  that rolled a transaction back, or rejected a message, and without waiting for the answer accepted the same
  delivery in another transaction, was told that it had it. Somebody else was given it as well, and the
  transaction committed. It is now too late from the moment it is given back.
- **A broker that stopped leading could finish a write on queues it had rebuilt since.** A commit, an
  acknowledgement or a publication that was at its disk when it stepped down was applied after its log had
  been cut back to the new leader's. A message could be missing from its queues that was in its log, or
  the other way round, until it was restarted. It now finishes what it has before it follows anybody.
- **A replica never let go of a transaction whose leader had stopped without ending it.** What was in it
  stayed in memory, bodies as well, and if the leader's log had been pruned the next leadership could
  give its number to another transaction, whose commit then put both on the replica's queues. A prune now
  keeps how far the numbers have got.
- **A message sent again while its transaction was committing was stored twice.** Only from an AMQP
  producer that settles in two steps, lost its connection in that moment, and was back before the
  commit had reached the disk.
- **An AMQP transaction could be committed without a message that was refused.** Only if the message was
  sent as already settled, so that its sender could not be told: to a queue that was full, say. The
  commit is now rejected with `amqp:transaction:rollback`.
- **A message could be accepted over AMQP and stored nowhere.** Only from a producer that settles in two
  steps. The broker remembered its open deliveries by container id, link name and tag alone, which any
  client may choose. Another user giving the same three, on any queue, had the broker take the
  producer's message for one it already held. They could also see which tags the producer had open, and
  give them up. A producer using one link name for two queues could do it to itself. What is remembered
  is now for one user on one queue, and what an earlier release left is still recognised.
- **An open delivery that nobody could close kept its part of the log for good**, and could swallow a later
  message with the same tag: one sent as already settled, one settled or closed while it was being
  written or before its transaction committed, and any on a queue or subscription since deleted. A tag
  used again straight away could also have the wrong one of its two messages forgotten.
- **An AMQP message in several frames could leave its transaction.** If a later frame repeated the delivery
  id without the rest, the message was stored at once, and a rollback did not take it back.
- **A subscription removed during a transaction could come back after a restart**, as a queue that nobody
  reads, holding what the transaction had published to it. So could one whose own record had been pruned
  from the log. Both stay removed.
- **A message moved to the dead letter queue twice could stop the broker from starting.** It took a
  message at its redelivery limit and two ends for one delivery: a client that acknowledged it twice
  in a transaction and rolled that back, or that refused it just as its lease ran out. The operation
  failed, and at the next start the log was refused with `message N is already on queue`. A delivery
  now ends once. A broker that a release up to 0.3.2 left in that state starts under this one, with
  one copy of the message and a warning.
- **A follower could lose a message its leader had acknowledged.** Only with AMQP producers that settle
  in two steps (`rcv-settle-mode: second`) and a cluster. One that settled a delivery or closed its
  link on a broker that was no longer the leader had that broker write a record of its own, in the
  place of the leader's next one. If the broker was elected later, that record was missing. Such a
  client is now disconnected with `amqp:connection:forced` and told who leads.
- **After a failover, a new message could be given the id of one in a prepared transaction.** One of the
  two was then lost when that transaction committed. The new leader counts those ids too.
- A message that was dead-lettered while a transaction still held an acknowledgement of it could be
  pruned from the log once that transaction committed, as could one a prune found on its way to the
  dead letter queue. Both are kept.
- A broker that stopped leading while a purge, a delete, a commit or a rollback was waiting for its disk
  could write to a log that was no longer its own, or leave a message where nobody would deliver it.
- An AMQP client that closed its link to a subscription that was not durable, and then settled something it
  had been sent on it, lost its whole connection. It is told `released`.
- An AMQP client whose session the broker had ended, for naming a transaction that was not open, lost its
  whole connection when it answered. It no longer does.
- An answer that was waiting for the disk when an AMQP client ended its session could be sent on the next
  session to use that channel, about a message of its own with the same number. It is not sent at all.
- An AMQP session that opened and closed consumers for a long time kept everything it knew of every message
  they had been sent and had not settled. Past the latest 4,096 it keeps the numbers only,
  and an older one accepted in a transaction is too late.
- An AMQP client whose link the broker had closed, because its queue was deleted or for a pre-settled
  message to a coordinator, lost its whole connection when it answered. It no longer does.
- `Message.acknowledge()` in a `CLIENT_ACKNOWLEDGE` session stopped at the first message whose lease had
  run out and left the rest to be delivered again. It acknowledges the rest and then throws.
- A message past its redelivery limit whose body could not be read stopped the return of expired
  deliveries on every queue. It stays on its own queue, and the log says so.
- **A subscription could be wider than the right it was made with.** `orders/#` was allowed by a rule for
  `orders/*`, and `#` by one for `*`, though the first takes in `orders` and the second took in names beginning
  with `$`.
- **Somebody removed from the user file stayed signed in** until they disconnected, with the roles they had.
- **A message could be put straight into somebody's subscription**, with the topic it claimed to come from
  written by the sender, by a client whose rules covered the queue's name, or by way of a dead letter queue.
- **An AMQP subscription that is not durable outlived its connection** unless its link was detached first.
  What was left behind went on collecting messages in memory until the broker was restarted.
- **One open transaction stopped every queue from being deleted.** Only one that has used the queue does now.
- **Deleting a subscription's queue broke its topic.** Every publication that matched it then failed.
  Upgrading mends a topic in that state. The subscription may go with its queue, and is there again once its
  subscriber subscribes.
- **A client that had prepared a transaction could decide a later one with the same identifier**, prepared by
  somebody else.
- **Refusals said things their reader was not allowed to know**: whether a subscription existed and what it was
  for, the topic behind a queue's name, the number of somebody else's transaction and how many were open. They
  no longer do, except that subscribing under a name in use still says that it is taken. Unsubscribing from
  a subscription somebody may not read is answered `SUBSCRIPTION_ERROR`, as if there were none, and not
  `NOT_AUTHORIZED`. The audit log has the topic and the transaction's number.
- **The list of queues went by the name of a subscription's queue and not by its topic.** It now has those whose
  topic the reader may `browse`, as the list of subscriptions does. A rule for `RelayMQ.SUB.*` shows none.
- **A consumer with no right to a queue could be left waiting on it.** Behind another that was waiting already, it
  was refused only when a message came, and if none did it was told that there was no message. It is refused
  at once.

## [0.3.2] - 2026-12-30

Take this one if clients that are not all trusted with the same queues and topics connect over AMQP.
Every release up to 0.3.1 has the faults below. A broker started with `--amqp-port off` does not.
Neither the log format (1) nor the wire protocol (13, and 12 as well) has changed since 0.2.0.
Upgrading is replacing the release and starting it, and so is going back.

### Fixed

- **A client allowed one topic could read a subscription to another over AMQP.** It had to give the
  client id and the subscription name of the durable subscription it was after, and nothing checked that
  subscription's own topic. It could then receive its messages.
- **A client allowed one queue could be handed messages from another over AMQP.** This took a consumer
  that had asked to be waited for (`expiry-policy: never`, which Qpid JMS sends for a durable
  subscriber) and lost its connection. Within a minute, or longer if the consumer had asked for longer,
  a client giving the same container id and link name was sent what was being kept for it, whatever
  queue it was from. What is kept is now for the same user on the same queue or topic.
- **AMQP told anybody signed in which queues exist.** A queue somebody may not use was refused with
  `amqp:not-found` if it was not there and `amqp:unauthorized-access` if it was. It is now
  `amqp:unauthorized-access` either way, and the attempt is in the audit log. Unsubscribing from a
  subscription somebody may not read is answered as if there were none.
- A subscription's own queue, `RelayMQ.SUB.` and its name, opened directly over AMQP now needs
  permission on the subscription's topic as well as a rule that covers the name of the queue.

## [0.3.1] - 2026-12-30

Take this one if anybody relies on the broker's log. In every release before it, somebody who knew no
password could add lines to the log that look like the broker's own. Neither the log format (1) nor the
wire protocol (13, and 12 as well) has changed since 0.2.0. Upgrading is replacing the release and
starting it, and so is going back. A program that reads the audit log should be checked against the two
changes below first.

### Fixed

- **Nobody can write their own lines in the broker's log.** A user name was logged as it was sent, line
  breaks included, so somebody with no password at all could add a line saying that an administrator
  had signed in. Anybody signed in could do it with the name their client gives itself, and with the
  name of a queue. Line breaks, control characters and characters that reverse text are now written as
  escapes such as `\n`, in the audit log and in everything else `bin/relaymq` prints. It is in every
  release up to 0.3.0: in a log written by one of those, a line is not proof that the broker wrote it.

### Changed

- In the audit log a user, queue or target is written in double quotes if it has a space, a double quote
  or an escape in it, begins with a parenthesis, or is empty, so that it cannot pass for another field.
  Something that reads those lines has to expect that. Other names are written as before.
- The audit log writes the address of a request to the admin port over TLS as numbers alone, as it does
  everywhere else. It used to put first the name the address is registered under, which whoever owns
  the address chooses.

## [0.3.0] - 2026-12-30

The release for whoever looks after a broker: a console you sign in to and out of, a limit on guessing
passwords, and a broker that says what is wrong with its TLS files. Neither the log format (1) nor the
wire protocol (13, and 12 as well) has changed since 0.2.0. Upgrading is replacing the release and
starting it, and so is going back.

Two things may surprise somebody upgrading. The limit on wrong passwords is on, so a service left with an
old one is now told to wait, and so is anything else that signs in as the same user from the same
address (of IPv6, the same /64 network) until the old one is put right. And a broker whose TLS key does
not belong to its certificate, which used to start and serve nobody, does not start.

### Added

- **A limit on wrong passwords.** After five for one user from one address, each further try has to wait:
  a second, then twice as long every time, up to five minutes. Until then no password is looked at, not
  even the right one. An address has a limit as well: after fifty different wrong passwords from it in an
  hour, everybody signing in from there waits. It is one count across the native port, AMQP and the
  admin port, it is on by default, and `--max-login-failures` changes the five, and the fifty with it,
  or switches it off. Do one of those if your clients reach the broker through something that makes them
  all come from one address. Clients are told `TOO_MANY_ATTEMPTS` (an older one shows `INTERNAL_ERROR`
  and the same sentence), AMQP clients the SASL outcome `sys-temp`, and the admin port answers `429`.

### Changed

- **The broker refuses to start with a TLS key that belongs to another certificate.** It used to
  start, say that it was listening, and fail every client's handshake. It now names the two files and
  exits with status 2.
- **The console has a new look.** An overview with live charts of the traffic and of what is waiting,
  a page each for queues, subscriptions, replication and maintenance, a filter for finding a queue, and
  a bar that says whether the numbers are still being updated. It asks before anything destructive in a
  window of its own, with a button that says what it will do.
- **The console has a sign-in page, and a way to sign out.** It replaces the browser's own password
  dialog, which could not be signed out of. A session ends after thirty minutes unused, after twelve
  hours, and when the user file is re-read. The console's page itself is now served without a password;
  everything it shows still needs one. Scripts that send a password with each request are not affected.

### Fixed

- **A TLS key or certificate that cannot be used is refused in a sentence.** A wrong or missing key
  password, a password for a key that has none, a key in the older `BEGIN RSA PRIVATE KEY` form, a
  chain in the wrong order and a file with nothing usable in it were each a stack trace and exit
  status 1. The broker now names the file, says what is wrong with it, and exits with status 2 like
  any other start it refuses. To a program that embeds the broker, `RelayMqServer.start` throws
  `IllegalArgumentException` for these in place of `IllegalStateException`.
- **The console no longer runs things together.** The version touched the badge beside it, the buttons
  in a table row touched each other, and a transaction's format did not line up with its heading.

## [0.2.1] - 2026-12-29

Take this one. Every release before it can lose messages it has acknowledged, if the disk refuses a
write and the broker is then restarted. It also stops a replica that is catching up from slowing its
leader to a crawl.

### Changed

- **The broker stops when a write to its log fails.** `bin/relaymq` says what failed and exits with
  status 3. Restart it, or run it under something that does. A program that embeds the broker is
  told through `QueueManager.onLogFailure`; its log refuses every write until it is opened again.

### Fixed

- **A replica catching up brought the leader almost to a stop.** Each request it made was answered by
  reading through a segment from the start, with every producer and consumer waiting. On a segment
  of many small messages that took the leader from thousands of messages a second to six. The leader
  now goes almost straight to the record and holds nobody up while it reads.
- A replica that asked a leader for a record damaged on the leader's disk was told there was nothing
  new, for ever. It is now told of an error, and the leader logs it.
- **Messages acknowledged after a failed write to the log were lost at the next restart.** The broker
  went on writing beyond the place the failed write had left empty, and recovery cut the log off
  there. A message could also be acknowledged while its record was still being written by another
  thread, and be lost if the power went or the write failed in that moment. Both are in 0.1.0, 0.1.1
  and 0.2.0. If one of those has reported a failed write or force and is still running, have its
  messages consumed before restarting it. That saves the messages and not the record of their having
  been consumed, so expect many of them to be delivered a second time after the restart.
- A replica whose disk refused a write no longer goes on asking its leader for more, which counted as
  having stored what it had been sent.
- Stopping a broker started with `--sync interval` while it was flushing could leave the last messages
  unforced.

### Compatibility

- Wire protocol version **13**, and **12** as well; log segment format version **1**. Neither has
  changed since 0.2.0, so clients and brokers can be moved in any order, one at a time, and back.
- **The broker now stops where it used to carry on.** Something has to start it again when it exits
  with status 3: a service manager, a container's restart policy, or a loop in a script.

## [0.2.0] - 2026-12-29

Upgrading. This release opens what 0.1.x left behind and works beside it while the rest catches up,
so a cluster can be moved to it one broker at a time with its clients connected. Making that true
meant reading a good deal of code again, and it also fixes what that found: several ways to exhaust a
broker or guess at its passwords without an account, and several rare ways for a cluster to lose a
write it had acknowledged.

### Added

- **Upgrading in place.** A release now opens the data directory an earlier release left, back to
  0.1.0, with no migration step: stop the broker, replace the release, start it on the same
  directory. An older log is read where it lies and is never rewritten; the newer release's own
  records go into new segments beside it. The procedure, for one broker and for a cluster, is
  under [Upgrading](README.md#upgrading) in the README.
- **Upgrading one broker at a time, with clients connected.** A client and a broker, and two brokers
  of a cluster, now agree on a protocol version instead of having to be the same. This release works
  with 0.1.0 and 0.1.1 in every pairing: their clients with this broker, this client with their
  brokers, and both in one cluster, elections included.
- `relaymq-admin info`, `GET /api/v1/broker` and `BrokerStatistics` report the oldest protocol
  version the broker speaks and the log format it writes. `RelayMqClient.protocolVersion()` says
  which version a connection agreed.
- A leader refuses a replica that could not read the log format it writes, sending it nothing and
  discarding nothing, until the replica is upgraded (`LOG_FORMAT_UNSUPPORTED`). No release has
  changed the format yet.

### Security

- **One connection could try many passwords.** On both listeners a client that wrote its logins
  without waiting for answers had every one of them checked, although the connection was closed
  after the first refusal. On the native listener a right one among them was let in. The first
  refusal is now the last thing that connection gets.
- **An AMQP peer that left the login out was given a session.** It could not read or write a queue,
  but it took a place in the connection count and could tell from the answers which queues exist.
  Anything before the login is complete now ends the connection.
- **A client that had not logged in could use up the broker's memory**, on either listener: by never
  reading its answers, by sending faster than its frames were dealt with, or by promising large
  frames and sending most of each. The broker now stops reading from a client that is not reading,
  or that has too much waiting, and before the login no frame may be larger than 64 KiB.
- **A connection that never logged in was kept for ever**, and counted against no limit. It is
  now closed after thirty seconds.

All of these are in 0.1.0 and 0.1.1. Take this release if either listener can be reached by anybody you
would not give an account to.

### Changed

- **`promote` on a member of a cluster that elects its leader now needs `--force`.** It could make
  the cluster discard writes acknowledged since, however up to date the promoted broker was.
- **A message has a limit that counts what goes with it**: 16 MiB less 4 KiB for the body,
  properties and destination together, and 16 MiB less 64 KiB for the body. For a publication the
  names of the durable subscriptions it goes to count as well, at twelve bytes and the name for each.
  Most messages past these could be accepted before, and then not delivered to a native or JMS
  consumer or copied to a replica. Two kinds did work, and are now refused: a message within about
  4 KiB of the old limit, and an AMQP message with a body in the last 64 KiB below it that was read
  over AMQP by a broker with no replicas.
- A connection has thirty seconds to log in, on either listener.
- A native client that is refused has five seconds to hang up before the broker does, so that the
  reason is not lost to a connection reset.
- In the Java client, `BrokerStatistics` has two more components, which matters only to code that
  constructs one.
- **A data directory written by a newer release is refused as that, not as corruption.** An older
  release pointed at one stops before replaying any of it, names the log format it found and the ones
  it reads, and says to start the release that wrote it. The directory is left exactly as it was.
  The same condition used to be reported with the wording of a damaged log.

### Fixed

- **A follower behind by a run of large messages might never catch up.** The leader could collect
  more than the 16 MiB that fit in one answer, and then sent none. Upgrading only the follower is
  enough to get it past this, after a wait; between two brokers of this release it does not happen.
- **Two brokers could be elected in one epoch**, if one of them voted for the other at the moment it
  was about to stand itself. Rare, and it would have lost acknowledged writes.
- **A follower could be left following nobody**, refusing its leader's records as out of date and
  never standing for election, after an election that nobody won. The leader now hears of it and the
  cluster elects again.
- **A write could be confirmed a moment before it was on the disk**, on a broker with a replica, if
  the replica fetched while the write was being forced. A power cut in that moment would have lost it.
- A superseded leader could make a follower discard records its successor had written.
- **A replica could be made to discard far more than it had wrong**, up to its whole log, after a
  leadership that nobody else had heard of. Until it had fetched them again, records that had been
  acknowledged were on one broker fewer than promised. It now discards that leadership and nothing
  else, when both ends are on this release.
- **Two brokers that had led the same epoch number could end with different logs and not notice**,
  after a promotion by hand or two brokers started as leaders.
- **A write could be acknowledged by a leadership it was not made in**, if the broker stopped leading
  and led again while the write was waiting for its replicas. It is now refused when the leadership
  ends, as `NOT_REPLICATED`.
- A voter could judge a candidate against a log that was still being added to, and so elect a broker
  that did not have a write acknowledged a moment before.
- A replica that asked for a record just as it was pruned could be sent later ones in its place.
- A client that was hung up on for an error could be handed messages for the five seconds until its
  socket closed, and nobody else would see them until then.
- An AMQP peer whose frame was too large was told so only if nothing more of it arrived, and a message
  an AMQP sender abandoned partway was never let go of.
- A client whose broker went away in the moment of reconnecting never tried again.
- An answer the broker could not send is now an error, where the client waited for nothing.
- **A replica behind a leader on a newer release says so.** It refuses a batch holding a record it
  cannot read without writing any of the batch, and logs that upgrading it is the fix, where it
  used to log that it could not make the records durable.
- **A log record with bytes after its last field is refused.** It was read as far as the fields the
  broker knew and the rest ignored, which is how an older release would have dropped, without a
  word, whatever a newer one had added. No release has written such a record.

### Compatibility

- Wire protocol version **13**, and **12** as well, which is what 0.1.0 and 0.1.1 speak. Log segment
  format **1**, unchanged. Interchangeable with 0.1.0 and 0.1.1 in both directions: data
  directories, clients and replicas alike.
- In a cluster, upgrade the followers first and the leader last. A follower that was down while
  large messages were written may take half a minute to begin catching up from a 0.1.x leader.
- From here on a release that changes the log format reads the older one in place. Going **back**
  across such a release means restoring a copy of the data directory taken before it; an older
  release refuses a directory a newer format has been written into.

### Known limits

- **After a write to the log fails, restart the broker at once.** If the disk refuses a write, the
  producer is told, but the broker carries on, and what it acknowledges from then on is lost at its
  next restart. The free-space floor makes a full disk, the likeliest cause, unlikely. 0.1.0 and
  0.1.1 do the same.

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
