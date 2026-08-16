package ru.vadim.rxjava;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Scheduler backed by a cached pool, suitable for short blocking I/O tasks. */
public final class IOThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newCachedThreadPool(new NamedDaemonThreadFactory("rx-io-"));

    @Override
    public void execute(Runnable task) {
        executor.execute(Objects.requireNonNull(task, "task"));
    }
}
