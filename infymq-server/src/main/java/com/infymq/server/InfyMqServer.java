package com.infymq.server;

import com.infymq.core.QueueManager;
import com.infymq.protocol.Protocol;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Serves a {@link QueueManager} over the INFYMQ wire protocol.
 *
 * <h2>Why there are three thread pools</h2>
 *
 * <p>Queue manager operations block on {@code fsync}. Running them on a Netty event loop would stall
 * every other connection that loop serves for the length of a disk write, so there are three pools
 * with distinct jobs:
 *
 * <ul>
 *   <li><b>acceptors</b> — accept connections and nothing else.</li>
 *   <li><b>I/O threads</b> — read and write sockets, frame and unframe. Never touch the broker, so
 *       they never block on disk.</li>
 *   <li><b>broker threads</b> — run {@link CommandHandler}. These are the ones allowed to block.</li>
 * </ul>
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
 * <p>There is none yet: no TLS, no authentication, no authorization. The default binds to loopback
 * for that reason, and binding further logs a warning.
 */
public final class InfyMqServer implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(InfyMqServer.class.getName());

    private final ServerConfig config;
    private final CommandHandler commands;
    private final CommandDispatcher dispatcher;
    private final QueueManager manager;

    private final EventLoopGroup acceptors;
    private final EventLoopGroup ioThreads;
    private final EventExecutorGroup brokerThreads;
    private final ScheduledExecutorService housekeeping;

    private Channel serverChannel;
    private boolean closed;

    private InfyMqServer(QueueManager manager, ServerConfig config) {
        this.manager = manager;
        this.config = config;
        this.commands = new CommandHandler(manager);
        this.acceptors = new MultiThreadIoEventLoopGroup(
                config.acceptorThreads(), NioIoHandler.newFactory());
        this.ioThreads = new MultiThreadIoEventLoopGroup(
                config.ioThreads(), NioIoHandler.newFactory());
        this.brokerThreads = new DefaultEventExecutorGroup(config.brokerThreads());
        this.housekeeping = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "infymq-housekeeping");
            thread.setDaemon(true);
            return thread;
        });
        // Parked requests are woken on broker threads, and timed out by the housekeeping scheduler:
        // completing a timeout is a few microseconds of work and does not deserve a pool of its own.
        this.dispatcher = new CommandDispatcher(manager, commands, brokerThreads, housekeeping,
                config.maxGetWait().toMillis());
    }

    /**
     * Binds the listener and begins accepting connections.
     *
     * <p>Returns once the socket is bound, so a caller that gets a server back can connect to it
     * immediately — which is what makes {@link ServerConfig#ephemeral()} usable from a test without
     * polling for readiness.
     */
    public static InfyMqServer start(QueueManager manager, ServerConfig config)
            throws InterruptedException {
        InfyMqServer server = new InfyMqServer(manager, config);
        try {
            server.bind();
        } catch (InterruptedException | RuntimeException e) {
            server.shutdownPools();
            throw e;
        }
        return server;
    }

    private void bind() throws InterruptedException {
        if (config.isExposedBeyondLoopback()) {
            LOG.warning(() -> "binding to " + config.bindAddress()
                    + ": this build has no authentication, so anyone who can reach this port can "
                    + "read and write every queue");
        }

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
                        channel.pipeline()
                                .addLast("frameDecoder", new CommandFrameDecoder(config.maxFrameBytes()))
                                .addLast("frameEncoder", new ResponseFrameEncoder())
                                // On the broker pool, not the I/O pool: this one blocks on disk.
                                .addLast(brokerThreads, "broker",
                                        new BrokerChannelHandler(dispatcher));
                    }
                });

        serverChannel = bootstrap
                .bind(new InetSocketAddress(config.bindAddress(), config.port()))
                .sync()
                .channel();

        long periodMillis = config.housekeepingPeriod().toMillis();
        housekeeping.scheduleWithFixedDelay(this::runHousekeeping,
                periodMillis, periodMillis, TimeUnit.MILLISECONDS);

        LOG.info(() -> "INFYMQ protocol v" + Protocol.VERSION + " listening on "
                + config.bindAddress() + ":" + port());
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
    }

    /**
     * The port actually bound.
     *
     * <p>Worth asking for even when a port was configured, and essential when {@code 0} was, since
     * that asks the operating system to choose.
     */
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
        // Release parked requests before the scheduler goes, or they would wait out their timeouts
        // against a scheduler that will never run them.
        dispatcher.close();
        housekeeping.shutdownNow();
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
        shutdownPools();
        LOG.info("INFYMQ listener stopped");
    }

    private void shutdownPools() {
        // Quiet period zero: the listener is already closed, so waiting for more work to arrive
        // would only slow shutdown down.
        acceptors.shutdownGracefully(0, 2, TimeUnit.SECONDS);
        ioThreads.shutdownGracefully(0, 2, TimeUnit.SECONDS);
        brokerThreads.shutdownGracefully(0, 2, TimeUnit.SECONDS);
    }
}
