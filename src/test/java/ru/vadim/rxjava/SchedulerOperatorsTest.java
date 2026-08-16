package ru.vadim.rxjava;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchedulerOperatorsTest {
    private static final long TIMEOUT_SECONDS = 3;

    @Test
    void schedulersExecuteTasksOnTheirDedicatedThreadTypes() throws InterruptedException {
        assertSchedulerThread(new IOThreadScheduler(), "rx-io-");
        assertSchedulerThread(new ComputationScheduler(), "rx-computation-");
        assertSchedulerThread(new SingleThreadScheduler(), "rx-single-");
    }

    @Test
    void subscribeOnRunsSourceOnSelectedScheduler() throws InterruptedException {
        Scheduler scheduler = new SingleThreadScheduler();
        AtomicReference<String> sourceThread = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onComplete();
        }).subscribeOn(scheduler).subscribe(completingObserver(completed));

        assertTrue(completed.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(sourceThread.get().startsWith("rx-single-"));
    }

    @Test
    void observeOnPreservesOrderAndMovesNotificationsToSelectedScheduler() throws InterruptedException {
        Scheduler scheduler = new SingleThreadScheduler();
        List<Integer> items = new ArrayList<>();
        AtomicReference<String> observerThread = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).observeOn(scheduler).subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                items.add(item);
                observerThread.set(Thread.currentThread().getName());
            }

            @Override
            public void onError(Throwable throwable) {
                completed.countDown();
            }

            @Override
            public void onComplete() {
                completed.countDown();
            }
        });

        assertTrue(completed.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3), items);
        assertTrue(observerThread.get().startsWith("rx-single-"));
    }

    @Test
    void flatMapCompletesAfterConcurrentInnerSources() throws InterruptedException {
        Scheduler scheduler = new IOThreadScheduler();
        CountDownLatch bothStarted = new CountDownLatch(2);
        CountDownLatch releaseInnerSources = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        ConcurrentLinkedQueue<Integer> items = new ConcurrentLinkedQueue<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        }).flatMap(number -> Observable.<Integer>create(inner -> scheduler.execute(() -> {
            bothStarted.countDown();
            try {
                releaseInnerSources.await();
                inner.onNext(number);
                inner.onComplete();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                inner.onError(exception);
            }
        }))).subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                items.add(item);
            }

            @Override
            public void onError(Throwable throwable) {
                completed.countDown();
            }

            @Override
            public void onComplete() {
                completed.countDown();
            }
        });

        assertTrue(bothStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals(0, items.size(), "inner sources must wait for the release signal");
        releaseInnerSources.countDown();
        assertTrue(completed.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2), items.stream().sorted().toList());
    }

    private static void assertSchedulerThread(Scheduler scheduler, String expectedPrefix) throws InterruptedException {
        CountDownLatch executed = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();
        scheduler.execute(() -> {
            threadName.set(Thread.currentThread().getName());
            executed.countDown();
        });
        assertTrue(executed.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith(expectedPrefix));
    }

    private static Observer<Object> completingObserver(CountDownLatch completed) {
        return new Observer<>() {
            @Override
            public void onNext(Object item) {
            }

            @Override
            public void onError(Throwable throwable) {
                completed.countDown();
            }

            @Override
            public void onComplete() {
                completed.countDown();
            }
        };
    }
}
