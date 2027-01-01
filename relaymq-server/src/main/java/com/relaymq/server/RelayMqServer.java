package com.relaymq.server;

import com.relaymq.core.QueueManager;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import io.netty.util.concurrent.GlobalEventExecutor;

import com.relaymq.protocol.VersionRange;
import com.relaymq.server.amqp.AmqpChannelHandler;
import com.relaymq.server.amqp.AmqpLinkRegistry;
import com.relaymq.server.amqp.AmqpConnection;
import com.relaymq.server.amqp.AmqpFrameDecoder;
import com.relaymq.server.admin.AdminEndpoint;
import com.relaymq.server.metrics.MetricsEndpoint;
import com.relaymq.server.metrics.PrometheusExporter;
import com.relaymq.server.replication.ReplicationService;
import com.relaymq.server.security.TlsConfig;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Serves a {@link QueueManager} over the RelayMQ wire protocol.
 *
 * <h2>Why there are five thread pools</h2>
 *
 * <p>Queue manager operations block on {@code fsync}. Running them on a Netty event loop would stall
 * every other connection that loop serves for the length of a disk write, so there are five pools
 * with distinct jobs:
 *
 * <ul>
 *   <li><b>acceptors</b> — accept connections and nothing else.</li>
 *   <li><b>I/O threads</b> — read and write sockets, frame and unframe. Never touch the broker, so
 *       they never block on disk.</li>
 *   <li><b>broker threads</b> — run {@link CommandHandler}. These are the ones allowed to block.</li>
 *   <li><b>AMQP threads</b> — the same job for the AMQP listener, in a pool of their own.</li>
 *   <li><b>apply threads</b> — finish a write in memory once the disk has it.</li>
 * </ul>
 *
 * <p>The last of those is small and exists for one reason: <b>an apply must never queue behind a
 * thread that is waiting for it.</b> A purge, a delete and a close each wait for every appended
 * record to be applied before they touch anything, and they wait by blocking the broker thread they
 * are on. Scheduling applies onto the broker pool therefore deadlocks whenever the pool hands one to
 * a thread already waiting in that way -- certainly on a single-threaded pool, and one time in
 * {@code n} on a pool of {@code n}. The broker hung exactly so, with no stack trace and no timeout
 * able to break it, because the wait swallows interrupts to keep an interrupt away from the log's
 * channel. An apply takes the queue manager's lock and no disk, so a pool of its own costs almost
 * nothing and makes the cycle impossible: the thread that owes the apply is never the thread
 * awaiting it. {@code AppliesAreNotStarvedTest} is the regression.
 *
 * <p>The broker pool is a {@link DefaultEventExecutorGroup}, which pins each channel to one of its
 * threads for that channel's lifetime. A client's commands are therefore handled strictly in the
 * order it sent them, which a plain thread pool would not guarantee.
 *
 * <p>Throughput is bounded by the queue manager's single lock, not by these pools. Extra broker
 * threads keep connections from blocking each other at the handler, but the work itself still
 * serialises inside the core. Breaking up that lock is the next throughput step, and is deliberately
 * not attempted here.
 *
 * <h2>Security</h2>
 *
 * <p>TLS, authentication and authorization all come from the {@link ServerConfig#security()}
 * configuration. The TLS context is built once here and the {@code SslHandler} goes first in the
 * pipeline, so everything after it sees decrypted bytes and the session's encryption state is read
 * off the channel rather than from anything a client claims. A TLS setup that fails is fatal: a
 * broker that bound without the encryption it was configured for would be serving plaintext on the
 * port its clients believe is encrypted.
 *
 * <p>The default configuration authenticates nobody and permits everything, which is why the default
 * also binds to loopback; {@link ServerConfig} refuses to combine an unenforced policy with a
 * routable address.
 */
public final class RelayMqServer implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(RelayMqServer.class.getName());

    private final ServerConfig config;
    private final CommandHandler commands;
    private final CommandDispatcher dispatcher;
    private final QueueManager manager;
    private final ReplicationService replication;

    private final EventLoopGroup acceptors;
    private final EventLoopGroup ioThreads;
    private final EventExecutorGroup brokerThreads;
    private final EventExecutorGroup amqpThreads;
    private final ExecutorService applyThreads;
    private final ScheduledExecutorService housekeeping;

    /**
     * Links whose connections have gone but which may be resumed.
     *
     * <p>One per broker rather than one per connection, which is the whole point: the connection
     * that resumes a link is by definition not the one that suspended it.
     */
    private final AmqpLinkRegistry suspendedLinks = new AmqpLinkRegistry();

    /** Null unless a metrics port was configured; see {@link ServerConfig#withMetricsPort(int)}. */
    private MetricsEndpoint metrics;

    /**
     * Null unless an admin port was configured; see
     * {@link ServerConfig#withAdmin(com.relaymq.server.admin.AdminConfig)}.
     */
    private AdminEndpoint admin;

    private final BrokerMetrics brokerMetrics;
    private final ConnectionLimit connections;

    /**
     * Every connection on either port, from before it can have said anything. A connection that is
     * being let in while the users are read again is told of that when it has been, and a later one
     * was let in by the new file.
     */
    private final ChannelGroup connected = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);

    private final long startedAtMillis = System.currentTimeMillis();

    private Channel serverChannel;
    private Channel amqpChannel;
    private boolean closed;
    private long lastPruneMillis = System.currentTimeMillis();

    /** The protocol versions this broker speaks, to clients and to other brokers alike. */
    private final VersionRange versions;

    private RelayMqServer(QueueManager manager, ServerConfig config, VersionRange versions) {
        this.manager = manager;
        this.config = config;
        this.versions = versions;
        this.replication = new ReplicationService(config.replication(), manager, versions);
        // One instance, shared by the BrokerInfo command and the metrics exporter. Two would be two
        // answers to "how long has this been up", and the first time they differed somebody would be
        // comparing a dashboard against a CLI and believing neither.
        this.brokerMetrics = new BrokerMetrics() {
            @Override
            public long uptimeMillis() {
                return System.currentTimeMillis() - startedAtMillis;
            }

            @Override
            public int parkedRequests() {
                return dispatcher == null ? 0 : dispatcher.parkedRequests();
            }
        };
        // One count for both listeners: what it protects is the process, which does not care which
        // port a socket came in on.
        this.connections = new ConnectionLimit(config.maxConnections());
        this.commands = new CommandHandler(manager, config.security(), brokerMetrics, replication,
                connections, versions);
        this.commands.whenUsersAreReloaded(() -> connected.forEach(
                channel -> channel.pipeline().fireUserEventTriggered(UsersReloaded.EVENT)));
        this.acceptors = new MultiThreadIoEventLoopGroup(
                config.acceptorThreads(), NioIoHandler.newFactory());
        this.ioThreads = new MultiThreadIoEventLoopGroup(
                config.ioThreads(), NioIoHandler.newFactory());
        this.brokerThreads = new DefaultEventExecutorGroup(config.brokerThreads());
        // A pool of its own for AMQP, so that no AMQP channel shares a thread with a native
        // connection. An AMQP continuation runs its write's apply on the channel's own thread, which
        // is safe only because nothing on these threads ever waits for an apply; a native connection
        // can purge or delete, and both of those wait exactly that way. See AmqpChannelHandler.
        this.amqpThreads = new DefaultEventExecutorGroup(config.brokerThreads());
        // Two, not one per core: these run the in-memory half of a write, which takes the queue
        // manager's lock and no disk, so they serialise on that lock anyway. The pool exists to be
        // *separate* from the broker pool rather than to be wide. Two instead of one only so that
        // one unexpectedly slow apply cannot hold up every other write.
        this.applyThreads = Executors.newFixedThreadPool(2, new ThreadFactory() {
            private final AtomicInteger next = new AtomicInteger();

            @Override
            public Thread newThread(Runnable runnable) {
                Thread thread = new Thread(runnable, "relaymq-apply-" + next.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            }
        });
        this.housekeeping = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "relaymq-housekeeping");
            thread.setDaemon(true);
            return thread;
        });
        // Parked requests are woken on broker threads, and timed out by the housekeeping scheduler:
        // completing a timeout is a few microseconds of work and does not deserve a pool of its own.
        this.dispatcher = new CommandDispatcher(manager, commands, brokerThreads, applyThreads,
                housekeeping, config.maxGetWait().toMillis(), replication);
    }

    /**
     * Binds the listener and begins accepting connections.
     *
     * <p>Returns once the socket is bound, so a caller that gets a server back can connect to it
     * immediately — which is what makes {@link ServerConfig#ephemeral()} usable from a test without
     * polling for readiness.
     */
    public static RelayMqServer start(QueueManager manager, ServerConfig config)
            throws InterruptedException, IOException {
        return start(manager, config, VersionRange.SPOKEN);
    }

    /**
     * Starts a broker that speaks fewer protocol versions than this build does.
     *
     * <p>For tests, which need a broker that behaves as an older or a newer release would. Not a
     * setting: one that holds a broker to an old version would be set during an upgrade and still be
     * there years later.
     */
    static RelayMqServer start(QueueManager manager, ServerConfig config, VersionRange versions)
            throws InterruptedException, IOException {
        RelayMqServer server = new RelayMqServer(manager, config, versions);
        try {
            // Before the socket is bound. A leader establishes its epoch before the first client can
            // connect, so no client is ever served under an epoch that is not yet in its log.
            server.replication.start();
            server.bind();
            // After the broker port, deliberately. A scraper that can reach the metrics endpoint
            // should be able to conclude the broker is up, so this binding last means the endpoint
            // never answers for a broker that has not finished starting -- and a failure to bind it
            // fails the start rather than leaving a broker running without the monitoring somebody
            // asked for.
            if (config.isMetricsEnabled()) {
                server.metrics = MetricsEndpoint.start(config.bindAddress(), config.metricsPort(),
                        new PrometheusExporter(manager, server.replication, server.brokerMetrics,
                                server.connections));
            }
            // Last of all, and for the same reason: the admin API answers questions about a broker,
            // so it should not be answering them before that broker has finished starting. It is
            // given the one dispatcher every client's commands go through, which is what makes
            // an action taken from a console indistinguishable -- in policy, in leadership and in
            // the audit log -- from the same action taken over the wire.
            if (config.isAdminEnabled()) {
                server.admin = AdminEndpoint.start(config.bindAddress(), config.admin(),
                        config.security(), server.dispatcher::answer);
            }
        } catch (InterruptedException | IOException | RuntimeException e) {
            server.closeAdmin();
            server.closeMetrics();
            server.replication.close();
            server.shutdownPools();
            throw e;
        }
        return server;
    }

    private void bind() throws InterruptedException {
        if (!config.security().isEnforcing()) {
            LOG.warning(() -> "binding to " + config.bindAddress()
                    + " with no authentication and an unrestricted policy: anyone who can reach "
                    + "this port can read and write every queue");
        }
        SslContext tls = buildTlsContext();

        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(acceptors, ioThreads)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .option(ChannelOption.SO_REUSEADDR, true)
                // A request/response protocol must not wait on Nagle's algorithm to coalesce
                // packets; that would add latency to every single command.
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        if (tls != null) {
                            // First in the pipeline: everything after it sees decrypted bytes, and
                            // nothing before it can read what a client sent.
                            channel.pipeline().addLast("tls",
                                    tls.newHandler(channel.alloc()));
                        }
                        CommandFrameDecoder decoder =
                                new CommandFrameDecoder(config.maxFrameBytes(), versions);
                        connected.add(channel);
                        channel.pipeline()
                                .addLast("frameDecoder", decoder)
                                .addLast("frameEncoder", new ResponseFrameEncoder(decoder))
                                // On the broker pool, not the I/O pool: this one blocks on disk.
                                .addLast(brokerThreads, "broker",
                                        new BrokerChannelHandler(dispatcher, decoder, tls != null,
                                                String.valueOf(channel.remoteAddress())));
                    }
                });

        serverChannel = bootstrap
                .bind(new InetSocketAddress(config.bindAddress(), config.port()))
                .sync()
                .channel();

        if (config.isAmqpEnabled()) {
            bindAmqp(tls);
        }

        long periodMillis = config.housekeepingPeriod().toMillis();
        housekeeping.scheduleWithFixedDelay(this::runHousekeeping,
                periodMillis, periodMillis, TimeUnit.MILLISECONDS);

        LOG.info(() -> "RelayMQ, speaking protocol " + versions + ", listening on "
                + config.bindAddress() + ":" + port());
    }

    /**
     * Binds the AMQP 1.0 listener.
     *
     * <p>A port of its own, sharing this broker's pools, its TLS context and its security
     * configuration. A port rather than a negotiation on the first one because the two protocols
     * open with different bytes and nothing announces which is coming: sniffing would mean holding
     * a client's first bytes while guessing who it is, and guessing wrong is a connection that
     * hangs rather than one that fails.
     *
     * <p>The same {@code SslContext}, so a broker configured for TLS is encrypted on both ports.
     * Binding one of them in the clear would make the encryption on the other decorative.
     */
    private void bindAmqp(SslContext tls) throws InterruptedException {
        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(acceptors, ioThreads)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        if (tls != null) {
                            channel.pipeline().addLast("tls", tls.newHandler(channel.alloc()));
                        }
                        AmqpFrameDecoder decoder =
                                new AmqpFrameDecoder(AmqpConnection.MAX_FRAME_SIZE);
                        connected.add(channel);
                        channel.pipeline()
                                .addLast("amqpFrameDecoder", decoder)
                                // On a pool of its own, not the broker pool. An AMQP connection
                                // runs its own applies on the thread it is pinned to, and a purge or
                                // a delete arriving on the native listener blocks a broker thread
                                // until every apply is done: shared threads would let a purge block
                                // the one thread a transfer's apply was queued on. See
                                // AppliesAreNotStarvedTest.aPurgeBehindAnAmqpTransfer.
                                .addLast(amqpThreads, "amqp",
                                        new AmqpChannelHandler(manager, config.security(),
                                                decoder, tls != null, suspendedLinks,
                                                // The broker pool: the one whose threads this
                                                // design allows to block. A connection's applies go
                                                // to its own AMQP thread, so a call that waits for
                                                // them must be made from anywhere but there.
                                                brokerThreads, connections,
                                                dispatcher.writeConcern()));
                    }
                });

        amqpChannel = bootstrap
                .bind(new InetSocketAddress(config.bindAddress(), config.amqpPort()))
                .sync()
                .channel();

        LOG.info(() -> "AMQP 1.0 listening on " + config.bindAddress() + ":" + amqpPort());
    }

    /**
     * The AMQP port actually bound.
     *
     * @throws IllegalStateException if no AMQP listener was configured
     */
    public int amqpPort() {
        if (amqpChannel == null) {
            throw new IllegalStateException("no AMQP listener is bound");
        }
        return ((InetSocketAddress) amqpChannel.localAddress()).getPort();
    }

    /**
     * Drops suspensions whose hold has run out, and puts their messages back on the queue.
     *
     * <p>The core would get there anyway -- a held delivery's lease lapses like any other, and
     * {@code runHousekeeping} above returns it. This clears the broker's own record of who it was
     * being held for, so a link reattaching later is told the truth rather than handed a delivery
     * somebody else now has.
     */
    /**
     * The registry of suspended AMQP links, for the test that covers the housekeeping sweep.
     *
     * <p>Package-private, and not part of this broker's surface. Filing a suspension any other way
     * means a real AMQP client asking for a hold and then dropping, which is a great deal of
     * machinery for asserting one line of scheduling -- that the tick gives up the holds that have
     * run out. Mutation testing had that line as the only survivor of this change.
     */
    AmqpLinkRegistry suspendedLinks() {
        return suspendedLinks;
    }

    private void sweepSuspendedLinks() {
        // The consumer never came back and never said anything, which is an abandonment rather than
        // a failure: see QueueManager.abandonAll. The work is in AmqpConnection because a closing
        // detach does the same two things to the same registry; this is only the schedule.
        int gaveUp = AmqpConnection.sweepExpiredHolds(manager, suspendedLinks);
        if (gaveUp > 0) {
            LOG.fine(() -> "gave up holding " + gaveUp
                    + " delivery/deliveries for links that did not come back");
        }
    }

    private void runHousekeeping() {
        try {
            int reclaimed = manager.runHousekeeping();
            if (reclaimed > 0) {
                LOG.fine(() -> "returned " + reclaimed + " message(s) whose leases had lapsed");
            }
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.WARNING, "housekeeping pass failed; will try again next period", e);
        }
        sweepSuspendedLinks();
        pruneIfDue();
    }

    /**
     * Prunes the log on its own, much slower, schedule.
     *
     * <p>On the housekeeping thread but not on the housekeeping period: returning lapsed leases has
     * to happen often, and a prune writes and deletes files, so running one every few seconds would
     * be busywork. Automatic because a broker nobody is watching must still bound its own disk use;
     * an operator who wants one now has {@link com.relaymq.protocol.Command.PruneLog}.
     *
     * <p>A failure is logged and dropped. Pruning is housekeeping: nothing a client was promised
     * depends on it, and the next pass will try again.
     */
    private void pruneIfDue() {
        long period = config.prunePeriod().toMillis();
        if (period <= 0) {
            return;
        }
        if (!manager.role().isLeader()) {
            // A follower's log must stay byte-identical to its leader's, and a prune writes records
            // of its own; see the known limits in the README.
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastPruneMillis < period) {
            return;
        }
        lastPruneMillis = now;
        try {
            QueueManager.PruneReport report = manager.pruneLog();
            if (!report.removedNothing()) {
                LOG.info(() -> "log prune removed " + report.segmentsRemoved() + " segment(s), "
                        + report.bytesReclaimed() + " byte(s)");
            }
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.WARNING, "log prune failed; will try again next period", e);
        }
    }

    /**
     * Builds the TLS context, or returns null for a plaintext listener.
     *
     * <p>Built once and shared by every connection: it holds the parsed certificate and key, and
     * re-reading them per connection would be both slow and a way for a half-written certificate
     * file to be picked up.
     *
     * <p>The protocol list is set explicitly rather than inherited from the JVM, so that running
     * this broker on an older or differently configured JVM cannot quietly re-enable a protocol
     * version nobody chose.
     */
    private SslContext buildTlsContext() {
        TlsConfig tls = config.security().tls();
        return tls == null ? null : tlsContext(tls);
    }

    /** The TLS a broker would serve from these files, or the refusal it would stop with. */
    static SslContext tlsContext(TlsConfig tls) {
        SslContext context;
        try {
            SslContextBuilder builder = SslContextBuilder
                    .forServer(tls.certificateChain().toFile(), tls.privateKey().toFile(),
                            tls.privateKeyPassword())
                    .protocols(TlsConfig.PROTOCOLS.toArray(String[]::new))
                    .clientAuth(switch (tls.clientCertificates()) {
                        case NONE -> ClientAuth.NONE;
                        case OPTIONAL -> ClientAuth.OPTIONAL;
                        case REQUIRED -> ClientAuth.REQUIRE;
                    });
            if (tls.clientCertificateAuthorities() != null) {
                // Only this authority's client certificates are accepted. Left unset, Netty would
                // use the JVM's default trust store and let any publicly issued certificate in.
                builder.trustManager(tls.clientCertificateAuthorities().toFile());
            }
            context = builder.build();
        } catch (Exception e) {
            // Fatal on purpose. A broker that bound without the TLS it was configured for would be
            // serving plaintext on the port its clients believe is encrypted. And an argument that
            // is refused, like a file that is not there: it is for whoever wrote the command line.
            throw new IllegalArgumentException(tls.explain(e), e);
        }
        tls.requireKeyOfCertificate();
        LOG.info(() -> "TLS enabled: " + TlsConfig.PROTOCOLS
                + ", client certificates " + tls.clientCertificates());
        return context;
    }

    private void closeMetrics() {
        if (metrics != null) {
            metrics.close();
            metrics = null;
        }
    }

    private void closeAdmin() {
        if (admin != null) {
            admin.close();
            admin = null;
        }
    }

    /**
     * The port metrics are served on, or {@code -1} if none were configured.
     *
     * <p>Worth asking for even when a port was configured, and essential when {@code 0} was, since
     * that asks the operating system to choose.
     */
    public int metricsPort() {
        MetricsEndpoint endpoint = metrics;
        return endpoint == null ? ServerConfig.METRICS_DISABLED : endpoint.port();
    }

    /** The port the admin API is served on, or {@code -1} if none was configured. */
    public int adminPort() {
        AdminEndpoint endpoint = admin;
        return endpoint == null
                ? com.relaymq.server.admin.AdminConfig.DISABLED : endpoint.port();
    }

    public int port() {
        if (serverChannel == null) {
            throw new IllegalStateException("server is not bound");
        }
        return ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    public String bindAddress() {
        return config.bindAddress();
    }

    /** How many consumer requests are currently parked waiting for a message. */
    public int parkedRequests() {
        return dispatcher.parkedRequests();
    }

    /**
     * How many clients are connected, on both listeners together.
     *
     * <p>Connected in the sense the connection limit counts: a session that has said who it is, not
     * a socket that has been accepted. A place is given back when the broker notices the
     * disconnection, which is shortly after the client's close returns and not during it.
     */
    public int connections() {
        return connections.open();
    }

    /** How many replicas are currently parked on a fetch. */
    public int parkedFetches() {
        return replication.parkedFetches();
    }

    public boolean isRunning() {
        return serverChannel != null && serverChannel.isActive();
    }

    /**
     * Stops accepting, lets connections finish, and shuts the pools down.
     *
     * <p>Does not close the queue manager: the server was handed one it does not own, and whoever
     * opened it decides when it stops.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        // The two HTTP endpoints first, so that nothing reads a broker that is taking itself apart
        // and reports the half-dismantled state as fact -- and, for the admin API, so that no
        // command is accepted after the decision to stop has been taken.
        closeAdmin();
        closeMetrics();
        // The follower loop first: it writes to the queue manager, and stopping it before the pools
        // go means nothing is still applying records while everything else is shutting down.
        replication.close();
        // Release parked requests before the scheduler goes, or they would wait out their timeouts
        // against a scheduler that will never run them.
        dispatcher.close();
        // shutdown, not shutdownNow. The housekeeping thread prunes, which writes to the log, and a
        // FileChannel is interruptible: interrupting a thread inside a channel operation closes the
        // channel for good. Cancelling the schedule and waiting for a pass in flight costs a moment;
        // interrupting one costs the log.
        housekeeping.shutdown();
        try {
            if (!housekeeping.awaitTermination(10, TimeUnit.SECONDS)) {
                LOG.severe("a housekeeping pass did not finish; not interrupting it, because that "
                        + "would close the log's channel");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (amqpChannel != null) {
            amqpChannel.close().syncUninterruptibly();
        }
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
        // Last, and before the pools: a put writes its record and then applies the message on a
        // broker thread, so a pool stopped underneath one leaves a record on the disk whose message
        // never reached a queue -- and a producer told the write could not be confirmed, for a
        // message recovery will produce. The listeners are already shut, so nothing new can arrive;
        // this is only the work already accepted. Bounded, because a disk that has stopped answering
        // must not stop a shutdown.
        if (!manager.awaitWritesApplied(Duration.ofSeconds(5))) {
            LOG.warning("some writes were still being made durable at shutdown; their producers "
                    + "have not been told they were accepted, and recovery may produce them");
        }
        // After the drain above, which needs these threads to run the applies it is waiting for, and
        // before the broker pool, which has nothing left to hand them.
        applyThreads.shutdown();
        try {
            if (!applyThreads.awaitTermination(5, TimeUnit.SECONDS)) {
                LOG.warning("an apply did not finish at shutdown");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        shutdownPools();
        LOG.info("RelayMQ listener stopped");
    }

    /**
     * Ends the connections, and then the threads on which their sessions give back what they held.
     *
     * <p>In that order and not all at once. The I/O threads close the sockets as they stop, and hand
     * the end of each session to its broker or AMQP thread. A pool that had stopped already refused
     * that, so a transaction went on holding its messages, in a queue manager that whoever opened it
     * may go on using, until their leases ran out. And that queue manager may be closed as soon as
     * this returns, so what the sessions write has to be over by then.
     */
    private void shutdownPools() {
        // Quiet period zero: the listener is already closed, so waiting for more work to arrive
        // would only slow shutdown down.
        acceptors.shutdownGracefully(0, 2, TimeUnit.SECONDS);
        ioThreads.shutdownGracefully(0, 2, TimeUnit.SECONDS);
        boolean closed = ioThreads.terminationFuture().awaitUninterruptibly(3, TimeUnit.SECONDS);
        brokerThreads.shutdownGracefully(0, 2, TimeUnit.SECONDS);
        amqpThreads.shutdownGracefully(0, 2, TimeUnit.SECONDS);
        // Bounded like everything here: a thread may be waiting for a disk that does not answer.
        if (!closed | !brokerThreads.terminationFuture().awaitUninterruptibly(3, TimeUnit.SECONDS)
                | !amqpThreads.terminationFuture().awaitUninterruptibly(3, TimeUnit.SECONDS)) {
            LOG.warning("some sessions had not given back what they held at shutdown; those messages "
                    + "are delivered again when their leases run out, or when the broker starts again");
        }
    }
}
