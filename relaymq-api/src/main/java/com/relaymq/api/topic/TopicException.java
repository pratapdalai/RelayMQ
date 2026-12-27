package com.relaymq.api.topic;

/**
 * A topic address or filter that cannot be read.
 *
 * <p>Thrown when the text is read, never while a publication is being routed. Once a filter has
 * been parsed, every address either matches it or does not; a filter that matches nothing is a
 * filter nobody publishes to, not an error. That is the same split selectors make, and for the same
 * reason: a subscriber learns about its own typo when it subscribes rather than by receiving
 * nothing for a week.
 */
public class TopicException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public TopicException(String message) {
        super(message);
    }
}
