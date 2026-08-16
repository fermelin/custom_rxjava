package ru.vadim.rxjava;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

final class SafeEmitter<T> implements Emitter<T>, Disposable {
    private final Observer<? super T> downstream;
    private final Object monitor = new Object();
    private final AtomicBoolean disposed = new AtomicBoolean();
    private final AtomicReference<Disposable> upstream = new AtomicReference<>();
    private boolean terminated;

    SafeEmitter(Observer<? super T> downstream) {
        this.downstream = Objects.requireNonNull(downstream, "downstream");
    }

    @Override
    public void onNext(T item) {
        synchronized (monitor) {
            if (terminated || disposed.get()) {
                return;
            }
            try {
                downstream.onNext(item);
            } catch (Throwable ignored) {
                dispose();
            }
        }
    }

    @Override
    public void onError(Throwable throwable) {
        Objects.requireNonNull(throwable, "throwable");
        synchronized (monitor) {
            if (terminated || disposed.get()) {
                return;
            }
            terminated = true;
            try {
                downstream.onError(throwable);
            } finally {
                disposeUpstream();
            }
        }
    }

    @Override
    public void onComplete() {
        synchronized (monitor) {
            if (terminated || disposed.get()) {
                return;
            }
            terminated = true;
            try {
                downstream.onComplete();
            } finally {
                disposeUpstream();
            }
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }

    @Override
    public void setDisposable(Disposable disposable) {
        Objects.requireNonNull(disposable, "disposable");
        if (!upstream.compareAndSet(null, disposable)) {
            disposable.dispose();
            return;
        }
        synchronized (monitor) {
            if (terminated || disposed.get()) {
                disposeUpstream();
            }
        }
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true)) {
            disposeUpstream();
        }
    }

    private void disposeUpstream() {
        Disposable disposable = upstream.get();
        if (disposable != null) {
            disposable.dispose();
        }
    }
}
