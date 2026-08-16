package ru.vadim.rxjava;

/** Schedules a task for asynchronous execution. */
@FunctionalInterface
public interface Scheduler {
    void execute(Runnable task);
}
