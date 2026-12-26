package com.relaymq.jms;

import jakarta.jms.JMSException;
import jakarta.jms.Queue;

import java.util.Objects;

/**
 * A queue destination.
 *
 * <p>Just a name. RelayMQ has no destination hierarchy and no temporary destinations, so there is
 * nothing for a destination object to carry beyond which queue it refers to, and making one costs
 * nothing and talks to no broker.
 */
public final class RelayMqQueue implements Queue {

    private final String name;

    public RelayMqQueue(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("queue name must not be blank");
        }
        this.name = name;
    }

    @Override
    public String getQueueName() throws JMSException {
        return name;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RelayMqQueue queue && name.equals(queue.name);
    }

    @Override
    public int hashCode() {
        return name.hashCode();
    }

    @Override
    public String toString() {
        return name;
    }
}
