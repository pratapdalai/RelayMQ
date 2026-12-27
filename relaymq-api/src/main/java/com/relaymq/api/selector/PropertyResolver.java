package com.relaymq.api.selector;

import com.relaymq.api.PropertyValue;

/**
 * What a selector reads a message through.
 *
 * <p>A selector is evaluated against identifiers, and this turns an identifier into a value. It is
 * an interface rather than a message type so that this module stays free of one: the broker resolves
 * against a stored message and its header fields, a client resolves against a message it is about to
 * send, and a test resolves against a map. One grammar, one evaluator, three callers.
 */
@FunctionalInterface
public interface PropertyResolver {

    /**
     * The value of an identifier, or null if the message has no such property.
     *
     * <p>Null means absent, which is what {@code IS NULL} asks about and what makes every comparison
     * mentioning it unknown. It does not mean "unset to nothing": a property that exists always has
     * a value, which is why {@link PropertyValue.StringValue} refuses a null of its own.
     */
    PropertyValue resolve(String identifier);
}
