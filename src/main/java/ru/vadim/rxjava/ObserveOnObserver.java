package ru.vadim.rxjava;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ObserveOnObserver<T> implements Observer<T>, Disposable {
    private final Emitter<T> downstream;
    private final Scheduler scheduler;
    private final ConcurrentLinkedQueue<Signal<T>> queue = new ConcurrentLinkedQueue<>();
    private final AtomicInteger workInProgress = new AtomicInteger();
    private final AtomicBoolean done = new AtomicBoolean();
    private final AtomicBoolean disposed = new AtomicBoolean();
    private final AtomicReference<Disposable> upstream = new AtomicReference<>();

    ObserveOnObserver(Emitter<T> downstream, Scheduler scheduler) {
        this.downstream = downstream;
        this.scheduler = scheduler;
    }

    void setUpstream(Disposable disposable) {
        if (!upstream.compareAndSet(null, disposable) || disposed.get()) {
            disposable.dispose();
        }
    }

    @Override
    public void onNext(T item) {
        if (done.get() || disposed.get()) {
            return;
        }
        queue.offer(Signal.next(item));
        scheduleDrain();
    }

    @Override
    public void onError(Throwable throwable) {
        if (done.compareAndSet(false, true) && !disposed.get()) {
            queue.offer(Signal.error(throwable));
            scheduleDrain();
        }
    }

    @Override
    public void onComplete() {
        if (done.compareAndSet(false, true) && !disposed.get()) {
            queue.offer(Signal.complete());
            scheduleDrain();
        }
    }

    private void scheduleDrain() {
        if (workInProgress.getAndIncrement() != 0) {
            return;
        }
        try {
            scheduler.execute(this::drain);
        } catch (Throwable throwable) {
            queue.clear();
            dispose();
            downstream.onError(throwable);
        }
    }

    private void drain() {
        int missed = 1;
        for (;;) {
            Signal<T> signal;
            while ((signal = queue.poll()) != null) {
                if (disposed.get() || downstream.isDisposed()) {
                    dispose();
                    return;
                }
                if (signal.error != null) {
                    downstream.onError(signal.error);
                    dispose();
                    return;
                }
                if (signal.complete) {
                    downstream.onComplete();
                    dispose();
                    return;
                }
                downstream.onNext(signal.item);
            }
            missed = workInProgress.addAndGet(-missed);
            if (missed == 0) {
                return;
            }
        }
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true)) {
            queue.clear();
            Disposable disposable = upstream.getAndSet(null);
            if (disposable != null) {
                disposable.dispose();
            }
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }

    private static final class Signal<T> {
        private final T item;
        private final Throwable error;
        private final boolean complete;

        private Signal(T item, Throwable error, boolean complete) {
            this.item = item;
            this.error = error;
            this.complete = complete;
        }

        private static <T> Signal<T> next(T item) {
            return new Signal<>(item, null, false);
        }

        private static <T> Signal<T> error(Throwable error) {
            return new Signal<>(null, error, false);
        }

        private static <T> Signal<T> complete() {
            return new Signal<>(null, null, true);
        }
    }
}
