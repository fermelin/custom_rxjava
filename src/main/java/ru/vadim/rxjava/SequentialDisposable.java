package ru.vadim.rxjava;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

final class SequentialDisposable implements Disposable {
    private final AtomicBoolean disposed = new AtomicBoolean();
    private final AtomicReference<Disposable> current = new AtomicReference<>();

    void replace(Disposable next) {
        if (disposed.get()) {
            next.dispose();
            return;
        }
        Disposable previous = current.getAndSet(next);
        if (previous != null) {
            previous.dispose();
        }
        if (disposed.get()) {
            Disposable value = current.getAndSet(null);
            if (value != null) {
                value.dispose();
            }
        }
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true)) {
            Disposable value = current.getAndSet(null);
            if (value != null) {
                value.dispose();
            }
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
