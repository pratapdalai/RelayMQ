package com.infymq.jms;

import jakarta.jms.JMSException;
import jakarta.jms.Queue;

import java.util.Objects;

/**
 * A queue destination.
 *
 * <p>Just a name. INFYMQ has no destination hierarchy and no temporary destinations, so there is
 * nothing for a destination object to carry beyond which queue it refers to, and making one costs
 * nothing and talks to no broker.
 */
public final class InfyMqQueue implements Queue {

    private final String name;

    public InfyMqQueue(String name) {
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
        return other instanceof InfyMqQueue queue && name.equals(queue.name);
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
