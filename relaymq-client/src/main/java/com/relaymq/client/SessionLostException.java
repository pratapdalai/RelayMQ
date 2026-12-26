package com.relaymq.client;

/**
 * The work being referred to belonged to a session that no longer exists.
 *
 * <p>Thrown when a transaction or a received message is used after the client has reconnected. A
 * reconnection is not transparent and this type exists so that it cannot be mistaken for one: the
 * broker rolled back the session's open transactions and returned its leased messages the moment the
 * old connection dropped.
 *
 * <p>Committing such a transaction would silently commit nothing, and acknowledging such a message
 * would silently acknowledge nothing while another consumer was already processing it. Failing
 * loudly is the only honest answer.
 */
public class SessionLostException extends RelayMqException {

    public SessionLostException(String message) {
        super(message);
    }
}
