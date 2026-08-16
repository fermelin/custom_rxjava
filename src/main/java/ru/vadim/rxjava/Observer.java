package ru.vadim.rxjava;

/** Receives notifications from an {@link Observable}. */
public interface Observer<T> {
    void onNext(T item);

    void onError(Throwable throwable);

    void onComplete();
}
