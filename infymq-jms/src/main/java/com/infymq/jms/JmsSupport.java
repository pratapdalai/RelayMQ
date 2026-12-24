package com.infymq.jms;

import com.infymq.client.BrokerException;
import com.infymq.client.ConnectionException;
import com.infymq.client.InfyMqException;
import com.infymq.client.RequestTimeoutException;
import com.infymq.client.SessionLostException;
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

    static final String CODE_CONNECTION_FAILED = "INFYMQ-CONNECTION";
    static final String CODE_TIMEOUT = "INFYMQ-TIMEOUT";
    static final String CODE_SESSION_LOST = "INFYMQ-SESSION-LOST";
    static final String CODE_BROKER_REFUSED = "INFYMQ-REFUSED";
    static final String CODE_DURABILITY = "INFYMQ-DURABILITY";
    static final String CODE_UNSUPPORTED = "INFYMQ-UNSUPPORTED";
    static final String CODE_SECURITY = "INFYMQ-SECURITY";
    static final String CODE_INTERNAL = "INFYMQ-INTERNAL";

    private JmsSupport() {
    }

    /** Wraps one of this library's failures as the JMS exception that matches it. */
    static JMSException toJmsException(InfyMqException cause) {
        JMSException failure = switch (cause) {
            // A security refusal gets the type the specification has for it, so an application can
            // tell "you may not" from "that did not work" without reading the message.
            case BrokerException broker when isSecurityRefusal(broker) ->
                    new jakarta.jms.JMSSecurityException(broker.getMessage(), CODE_SECURITY);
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
        return broker.errorCode() == com.infymq.protocol.ErrorCode.AUTHENTICATION_FAILED
                || broker.errorCode() == com.infymq.protocol.ErrorCode.NOT_AUTHORIZED
                || broker.errorCode() == com.infymq.protocol.ErrorCode.TLS_REQUIRED;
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
        return new JMSException("INFYMQ does not support " + feature + ": " + reason,
                CODE_UNSUPPORTED);
    }

    /**
     * The same refusal as {@link #unsupported}, for the methods that cannot throw a checked one.
     */
    static jakarta.jms.JMSRuntimeException unsupportedAtRuntime(String feature, String reason) {
        return new jakarta.jms.JMSRuntimeException(
                feature + " is not supported by INFYMQ: " + reason, CODE_UNSUPPORTED);
    }

    static IllegalStateException illegalState(String message) {
        return new IllegalStateException(message, CODE_INTERNAL);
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
                "INFYMQ is point-to-point only; " + destination.getClass().getName()
                        + " is not a queue", CODE_UNSUPPORTED);
    }

    /** Runs something that may throw this library's exceptions, rethrowing them as JMS ones. */
    interface BrokerCall<T> {
        T call();
    }

    static <T> T translating(BrokerCall<T> call) throws JMSException {
        try {
            return call.call();
        } catch (InfyMqException e) {
            throw toJmsException(e);
        }
    }

    static void translating(Runnable call) throws JMSException {
        try {
            call.run();
        } catch (InfyMqException e) {
            throw toJmsException(e);
        }
    }
}
