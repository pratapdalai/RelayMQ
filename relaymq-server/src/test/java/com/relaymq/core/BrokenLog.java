package com.relaymq.core;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.channels.FileChannel;

/**
 * Takes the file away from under a broker's log, so that its next write fails.
 *
 * <p>Here, in the core's package, for the reason {@link LaterLogFormat} is. The core's own tests
 * have a disk that fails once and then works, which is the harder case; what is wanted above the
 * core is only a log that has failed.
 */
public final class BrokenLog {

    private BrokenLog() {
    }

    public static void under(QueueManager manager) throws IOException, ReflectiveOperationException {
        Object segment = value(manager.log(), "active");
        ((FileChannel) value(segment, "channel")).close();
    }

    private static Object value(Object of, String name) throws ReflectiveOperationException {
        Field field = of.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(of);
    }
}
