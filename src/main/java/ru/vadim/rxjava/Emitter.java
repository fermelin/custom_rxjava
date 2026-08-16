package ru.vadim.rxjava;

/** Sends signals from an Observable source to its subscriber. */
public interface Emitter<T> {
    void onNext(T item);

    void onError(Throwable throwable);

    void onComplete();

    boolean isDisposed();

    void setDisposable(Disposable disposable);
}
