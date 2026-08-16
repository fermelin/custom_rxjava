package ru.vadim.rxjava;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Scheduler that executes tasks sequentially on one daemon thread. */
public final class SingleThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newSingleThreadExecutor(new NamedDaemonThreadFactory("rx-single-"));

    @Override
    public void execute(Runnable task) {
        executor.execute(Objects.requireNonNull(task, "task"));
    }
}
