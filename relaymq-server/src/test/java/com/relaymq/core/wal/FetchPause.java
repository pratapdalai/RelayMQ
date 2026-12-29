package com.relaymq.core.wal;

import com.relaymq.core.QueueManager;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Has something happen to a leader in the middle of answering a replica, once.
 *
 * <p>After the two logs were found to agree and before the records are read, which is the moment
 * the answer depends on nothing having changed in. It is microseconds long and no test would land
 * in it by trying.
 */
public final class FetchPause {

    private FetchPause() {
    }

    public static void before(QueueManager manager, Runnable happening)
            throws ReflectiveOperationException {
        Field field = QueueManager.class.getDeclaredField("log");
        field.setAccessible(true);
        AtomicBoolean once = new AtomicBoolean();
        ((WriteAheadLog) field.get(manager)).watchFetches(new WriteAheadLog.FetchWatcher() {
            @Override
            public void haveRead() {
                if (once.compareAndSet(false, true)) {
                    happening.run();
                }
            }
        });
    }
}
