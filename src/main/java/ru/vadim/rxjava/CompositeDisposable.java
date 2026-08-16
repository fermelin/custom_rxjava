package ru.vadim.rxjava;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

final class CompositeDisposable implements Disposable {
    private final Set<Disposable> disposables = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean disposed = new AtomicBoolean();

    void add(Disposable disposable) {
        if (disposed.get()) {
            disposable.dispose();
            return;
        }
        disposables.add(disposable);
        if (disposed.get() && disposables.remove(disposable)) {
            disposable.dispose();
        }
    }

    void remove(Disposable disposable) {
        disposables.remove(disposable);
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true)) {
            disposables.forEach(Disposable::dispose);
            disposables.clear();
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
