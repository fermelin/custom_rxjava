package ru.vadim.rxjava;

/** Represents a cancellable subscription. */
public interface Disposable {
    void dispose();

    boolean isDisposed();
}
