package com.relaymq.jms;

import com.relaymq.client.BrokerException;
import com.relaymq.client.ConnectionException;
import com.relaymq.client.RelayMqException;
import com.relaymq.client.RequestTimeoutException;
import com.relaymq.client.SessionLostException;
import jakarta.jms.IllegalStateException;
import jakarta.jms.InvalidDestinationException;
import jakarta.jms.JMSException;
import jakarta.jms.Queue;
import jakarta.jms.Destination;

/**
 * Translating between this library's exceptions and Jakarta Messaging's.
 *
 * <h2>Why the JMS error codes matter</h2>
 *
 * <p>{@link JMSException} carries an error code, and frameworks branch on it. Spring's
 * {@code JmsTemplate}, for one, decides whether to recover a connection by what the code says. So
 * the code is set from the cause rather than left null, which would make every failure look alike.
 */
final class JmsSupport {

    static final String CODE_CONNECTION_FAILED = "RelayMQ-CONNECTION";
    static final String CODE_TIMEOUT = "RelayMQ-TIMEOUT";
    static final String CODE_SESSION_LOST = "RelayMQ-SESSION-LOST";
    static final String CODE_BROKER_REFUSED = "RelayMQ-REFUSED";
    static final String CODE_DURABILITY = "RelayMQ-DURABILITY";
    static final String CODE_UNSUPPORTED = "RelayMQ-UNSUPPORTED";
    static final String CODE_SECURITY = "RelayMQ-SECURITY";
    static final String CODE_RESOURCE = "RelayMQ-RESOURCE";
    static final String CODE_INTERNAL = "RelayMQ-INTERNAL";

    private JmsSupport() {
    }

    /** Wraps one of this library's failures as the JMS exception that matches it. */
    static JMSException toJmsException(RelayMqException cause) {
        JMSException failure = switch (cause) {
            // A security refusal gets the type the specification has for it, so an application can
            // tell "you may not" from "that did not work" without reading the message.
            case BrokerException broker when isSecurityRefusal(broker) ->
                    new jakarta.jms.JMSSecurityException(broker.getMessage(), CODE_SECURITY);
            // A limit gets the type the specification has for "the provider is out of something".
            // It is the one refusal an application can sensibly wait out, and frameworks that
            // decide between retrying and giving up do it on the type.
            case BrokerException broker when broker.isResourceLimit() ->
                    new jakarta.jms.ResourceAllocationException(broker.getMessage(), CODE_RESOURCE);
            case BrokerException broker -> new JMSException(broker.getMessage(), CODE_BROKER_REFUSED);
            case ConnectionException ignored -> new JMSException(cause.getMessage(), CODE_CONNECTION_FAILED);
            case RequestTimeoutException ignored -> new JMSException(cause.getMessage(), CODE_TIMEOUT);
            case SessionLostException ignored -> new JMSException(cause.getMessage(), CODE_SESSION_LOST);
            default -> new JMSException(String.valueOf(cause.getMessage()), CODE_INTERNAL);
        };
        failure.setLinkedException(cause);
        failure.initCause(cause);
        return failure;
    }

    private static boolean isSecurityRefusal(BrokerException broker) {
        return broker.errorCode() == com.relaymq.protocol.ErrorCode.AUTHENTICATION_FAILED
                || broker.errorCode() == com.relaymq.protocol.ErrorCode.TOO_MANY_ATTEMPTS
                || broker.errorCode() == com.relaymq.protocol.ErrorCode.NOT_AUTHORIZED
                || broker.errorCode() == com.relaymq.protocol.ErrorCode.TLS_REQUIRED;
    }

    /** Wraps anything else that escaped. */
    static JMSException toJmsException(String message, Throwable cause) {
        JMSException failure = new JMSException(message, CODE_INTERNAL);
        if (cause instanceof Exception exception) {
            failure.setLinkedException(exception);
        }
        failure.initCause(cause);
        return failure;
    }

    /**
     * Reports a part of JMS this provider does not implement.
     *
     * <p>Always with the reason and what to use instead. A provider that throws a bare
     * {@code UnsupportedOperationException} leaves whoever hit it guessing whether they have found a
     * bug or a boundary.
     */
    static JMSException unsupported(String feature, String reason) {
        return new JMSException("RelayMQ does not support " + feature + ": " + reason,
                CODE_UNSUPPORTED);
    }

    /**
     * The same refusal as {@link #unsupported}, for the methods that cannot throw a checked one.
     */
    static jakarta.jms.JMSRuntimeException unsupportedAtRuntime(String feature, String reason) {
        return new jakarta.jms.JMSRuntimeException(
                feature + " is not supported by RelayMQ: " + reason, CODE_UNSUPPORTED);
    }

    static IllegalStateException illegalState(String message) {
        return new IllegalStateException(message, CODE_INTERNAL);
    }

    /**
     * The name of a destination, queue or topic.
     *
     * <p>One call rather than two because almost everything a producer does is the same either way:
     * it validates the destination, compares it with the one it was created for, and names it in an
     * error. Which of the two it is matters at exactly one point -- whether the send becomes a put
     * or a publish -- and that is asked with {@code instanceof} where it matters.
     */
    static String destinationNameOf(Destination destination) throws JMSException {
        if (destination == null) {
            throw new InvalidDestinationException("a destination is required", CODE_BROKER_REFUSED);
        }
        if (destination instanceof jakarta.jms.Topic topic) {
            return topic.getTopicName();
        }
        return queueNameOf(destination);
    }

    /** Checks a destination is a queue this provider can use, and returns its name. */
    static String queueNameOf(Destination destination) throws JMSException {
        if (destination == null) {
            throw new InvalidDestinationException("a destination is required", CODE_BROKER_REFUSED);
        }
        if (destination instanceof Queue queue) {
            return queue.getQueueName();
        }
        throw new InvalidDestinationException(
                "RelayMQ is point-to-point only; " + destination.getClass().getName()
                        + " is not a queue", CODE_UNSUPPORTED);
    }

    /** A time so many milliseconds after another, or the end of time if that is further than it goes. */
    static long addWithoutOverflow(long base, long delta) {
        long sum = base + delta;
        return sum < base ? Long.MAX_VALUE : sum;
    }

    /** Runs something that may throw this library's exceptions, rethrowing them as JMS ones. */
    interface BrokerCall<T> {
        T call();
    }

    static <T> T translating(BrokerCall<T> call) throws JMSException {
        try {
            return call.call();
        } catch (RelayMqException e) {
            throw toJmsException(e);
        }
    }

    static void translating(Runnable call) throws JMSException {
        try {
            call.run();
        } catch (RelayMqException e) {
            throw toJmsException(e);
        }
    }
}
