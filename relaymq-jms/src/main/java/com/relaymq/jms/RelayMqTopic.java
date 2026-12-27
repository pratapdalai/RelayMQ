package com.relaymq.jms;

import com.relaymq.api.topic.TopicFilter;

import jakarta.jms.JMSException;
import jakarta.jms.Topic;

import java.util.Objects;

/**
 * A topic destination.
 *
 * <p>Like {@link RelayMqQueue}, just a name, and making one talks to no broker: a topic is a path
 * through the topic tree rather than an object the broker holds, so there is nothing to create.
 *
 * <p>The name is checked as a <em>filter</em> rather than as an address, because a consumer may
 * subscribe to {@code orders/#} and a {@code Topic} is what it names when it does. Publishing to one
 * that holds a wildcard is refused at the send, where the mistake actually is -- a producer created
 * for {@code orders/#} has not done anything wrong until it sends.
 */
public final class RelayMqTopic implements Topic {

    private final String name;

    public RelayMqTopic(String name) {
        Objects.requireNonNull(name, "name");
        // Throws TopicException, which is a runtime exception, matching RelayMqQueue's refusal of a
        // blank name: creating a destination is a local call that either makes sense or does not.
        TopicFilter.parse(name);
        this.name = name;
    }

    @Override
    public String getTopicName() throws JMSException {
        return name;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RelayMqTopic topic && name.equals(topic.name);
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
