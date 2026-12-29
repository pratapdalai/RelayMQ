package com.relaymq.server;

import com.relaymq.protocol.Command;
import com.relaymq.protocol.ErrorCode;
import com.relaymq.protocol.FrameCodec;
import com.relaymq.protocol.Protocol;
import com.relaymq.protocol.Response;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * Something on a port that answers as it is told to.
 *
 * <p>Everything a broker does right is tested against a real one. This is for what a client or a
 * replica must survive and no broker built from this tree can be made to do: answer in a version
 * nobody offered, say something unreadable, hang up at the wrong moment, or lead an epoch that is
 * over.
 */
public final class ScriptedBroker implements AutoCloseable {

    /** Answer nothing, and leave the caller waiting. */
    public static final Response SILENCE = new Response.Error(ErrorCode.INTERNAL_ERROR, "silence");

    /** Answer with a frame that is well formed on the outside and nothing any release sends. */
    public static final Response UNREADABLE = new Response.Error(ErrorCode.INTERNAL_ERROR, "noise");

    /** Close the connection as soon as this has been written. */
    public record AndHangUp(Response answer) {
    }

    private final ServerSocket listener;
    private final Function<Command, Object> script;
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();

    /** Every command received, in order, over every connection. */
    public final List<Command> received = new CopyOnWriteArrayList<>();

    /** @param script answers one command, with a {@link Response} or an {@link AndHangUp} */
    public ScriptedBroker(int port, Function<Command, Object> script) throws IOException {
        this.script = script;
        this.listener = new ServerSocket(port, 50, InetAddress.getByName("127.0.0.1"));
        Thread acceptor = new Thread(this::accept, "scripted-broker-" + port);
        acceptor.setDaemon(true);
        acceptor.start();
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket socket = listener.accept();
                open.add(socket);
                Thread worker = new Thread(() -> serve(socket), "scripted-broker-connection");
                worker.setDaemon(true);
                worker.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    private void serve(Socket socket) {
        FrameCodec codec = FrameCodec.at(Protocol.OLDEST_VERSION);
        try (socket) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            while (true) {
                byte[] frame = new byte[in.readInt()];
                in.readFully(frame);
                FrameCodec.CommandEnvelope envelope = codec.decodeCommand(Unpooled.wrappedBuffer(frame));
                received.add(envelope.command());
                Object answer = script.apply(envelope.command());
                Response response = answer instanceof AndHangUp last ? last.answer() : (Response) answer;
                if (response == SILENCE) {
                    continue;
                }
                if (response == UNREADABLE) {
                    out.writeInt(Protocol.HEADER_BYTES);
                    out.writeByte(0x7f);
                    out.writeInt(envelope.correlationId());
                    out.write(new byte[Protocol.HEADER_BYTES - 5]);
                    out.flush();
                    continue;
                }
                ByteBuf buffer = Unpooled.buffer();
                codec.encodeResponse(buffer, envelope.correlationId(), response);
                byte[] bytes = new byte[buffer.readableBytes()];
                buffer.readBytes(bytes);
                out.write(bytes);
                out.flush();
                if (answer instanceof AndHangUp) {
                    return;
                }
                if (response instanceof Response.Connected connected
                        && connected.protocolVersion() >= Protocol.OLDEST_VERSION
                        && connected.protocolVersion() <= Protocol.VERSION) {
                    codec = FrameCodec.at(connected.protocolVersion());
                }
            }
        } catch (IOException e) {
            // The other end has gone, which is how every one of these ends.
        } finally {
            open.remove(socket);
        }
    }

    /** How many of the connections made to this are still open at the other end. */
    public int openConnections() {
        return open.size();
    }

    /** The commands of one kind, in the order they came. */
    public <C extends Command> List<C> received(Class<C> kind) {
        return received.stream().filter(kind::isInstance).map(kind::cast).toList();
    }

    @Override
    public void close() throws IOException {
        listener.close();
        for (Socket socket : open) {
            socket.close();
        }
    }
}
