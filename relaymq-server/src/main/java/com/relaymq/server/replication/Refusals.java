package com.relaymq.server.replication;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Who is being refused, why, and whether that is worth another line in the log.
 *
 * <p>A broker that cannot follow asks again every second or so, and has to: the other end may be a
 * different release a minute from now. Logged every time, the refusals bury everything else. Logged
 * once, the line that explains why a replica is not following has scrolled away by the time somebody
 * looks. So a reason is news when it changes, and again once a minute for as long as it lasts.
 */
final class Refusals {

    static final long REPEAT_NANOS = TimeUnit.MINUTES.toNanos(1);

    private record Refusal(String why, long saidAt) {
    }

    private final Map<String, Refusal> byName = new ConcurrentHashMap<>();
    private final LongSupplier nanoTime;

    Refusals() {
        this(System::nanoTime);
    }

    Refusals(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
    }

    /** Records a refusal, and says whether it should be logged where somebody will see it. */
    boolean isNews(String name, String why) {
        long now = nanoTime.getAsLong();
        Refusal before = byName.get(name);
        if (before != null && before.why().equals(why) && now - before.saidAt() < REPEAT_NANOS) {
            return false;
        }
        byName.put(name, new Refusal(why, now));
        return true;
    }

    /** Why {@code name} is being refused, or null if it is not. */
    String of(String name) {
        Refusal refusal = byName.get(name);
        return refusal == null ? null : refusal.why();
    }

    void forget(String name) {
        byName.remove(name);
    }

    void forgetAll() {
        byName.clear();
    }
}
