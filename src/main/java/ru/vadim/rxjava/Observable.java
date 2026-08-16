package ru.vadim.rxjava;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

/** A lazily subscribed sequence of values, an error, or completion. */
public final class Observable<T> {
    private final OnSubscribe<T> source;

    private Observable(OnSubscribe<T> source) {
        this.source = Objects.requireNonNull(source, "source");
    }

    public static <T> Observable<T> create(OnSubscribe<T> source) {
        return new Observable<>(source);
    }

    public Disposable subscribe(Observer<? super T> observer) {
        SafeEmitter<T> emitter = new SafeEmitter<>(observer);
        try {
            source.subscribe(emitter);
        } catch (Throwable throwable) {
            emitter.onError(throwable);
        }
        return emitter;
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return create(downstream -> {
            SequentialDisposable subscription = new SequentialDisposable();
            AtomicBoolean stopped = new AtomicBoolean();
            downstream.setDisposable(subscription);
            Disposable upstream = subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (stopped.get() || subscription.isDisposed() || downstream.isDisposed()) {
                        return;
                    }
                    try {
                        downstream.onNext(mapper.apply(item));
                    } catch (Throwable throwable) {
                        if (stopped.compareAndSet(false, true)) {
                            subscription.dispose();
                            downstream.onError(throwable);
                        }
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                    if (stopped.compareAndSet(false, true)) {
                        downstream.onError(throwable);
                    }
                }

                @Override
                public void onComplete() {
                    if (stopped.compareAndSet(false, true)) {
                        downstream.onComplete();
                    }
                }
            });
            subscription.replace(upstream);
        });
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return create(downstream -> {
            SequentialDisposable subscription = new SequentialDisposable();
            AtomicBoolean stopped = new AtomicBoolean();
            downstream.setDisposable(subscription);
            Disposable upstream = subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (stopped.get() || subscription.isDisposed() || downstream.isDisposed()) {
                        return;
                    }
                    try {
                        if (predicate.test(item)) {
                            downstream.onNext(item);
                        }
                    } catch (Throwable throwable) {
                        if (stopped.compareAndSet(false, true)) {
                            subscription.dispose();
                            downstream.onError(throwable);
                        }
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                    if (stopped.compareAndSet(false, true)) {
                        downstream.onError(throwable);
                    }
                }

                @Override
                public void onComplete() {
                    if (stopped.compareAndSet(false, true)) {
                        downstream.onComplete();
                    }
                }
            });
            subscription.replace(upstream);
        });
    }

    public <R> Observable<R> flatMap(
            Function<? super T, ? extends Observable<R>> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return create(downstream -> {
            CompositeDisposable subscriptions = new CompositeDisposable();
            AtomicInteger active = new AtomicInteger(1);
            AtomicBoolean terminated = new AtomicBoolean();
            Object stateLock = new Object();
            downstream.setDisposable(subscriptions);

            Observer<T> outerObserver = new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (terminated.get() || downstream.isDisposed() || subscriptions.isDisposed()) {
                        return;
                    }
                    final Observable<R> inner;
                    try {
                        inner = Objects.requireNonNull(mapper.apply(item), "flatMap mapper returned null");
                    } catch (Throwable throwable) {
                        fail(throwable);
                        return;
                    }

                    SequentialDisposable innerSlot;
                    synchronized (stateLock) {
                        if (terminated.get() || downstream.isDisposed() || subscriptions.isDisposed()) {
                            return;
                        }
                        active.incrementAndGet();
                        innerSlot = new SequentialDisposable();
                        subscriptions.add(innerSlot);
                    }
                    if (innerSlot.isDisposed() || terminated.get() || downstream.isDisposed()) {
                        subscriptions.remove(innerSlot);
                        return;
                    }
                    innerSlot.replace(inner.subscribe(new Observer<>() {
                        @Override
                        public void onNext(R innerItem) {
                            if (!terminated.get()) {
                                downstream.onNext(innerItem);
                            }
                        }

                        @Override
                        public void onError(Throwable throwable) {
                            fail(throwable);
                        }

                        @Override
                        public void onComplete() {
                            completeOne(innerSlot);
                        }
                    }));
                }

                @Override
                public void onError(Throwable throwable) {
                    fail(throwable);
                }

                @Override
                public void onComplete() {
                    completeOne(null);
                }

                private void fail(Throwable throwable) {
                    synchronized (stateLock) {
                        if (terminated.compareAndSet(false, true)) {
                            subscriptions.dispose();
                            downstream.onError(throwable);
                        }
                    }
                }

                private void completeOne(Disposable innerSlot) {
                    synchronized (stateLock) {
                        if (innerSlot != null) {
                            subscriptions.remove(innerSlot);
                        }
                        if (active.decrementAndGet() == 0 && terminated.compareAndSet(false, true)) {
                            subscriptions.dispose();
                            downstream.onComplete();
                        }
                    }
                }
            };

            Disposable outerDisposable = subscribe(outerObserver);
            subscriptions.add(outerDisposable);
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "scheduler");
        return create(downstream -> {
            SequentialDisposable subscription = new SequentialDisposable();
            downstream.setDisposable(subscription);
            try {
                scheduler.execute(() -> {
                    if (subscription.isDisposed() || downstream.isDisposed()) {
                        return;
                    }
                    subscription.replace(subscribe(new Observer<>() {
                        @Override
                        public void onNext(T item) {
                            downstream.onNext(item);
                        }

                        @Override
                        public void onError(Throwable throwable) {
                            downstream.onError(throwable);
                        }

                        @Override
                        public void onComplete() {
                            downstream.onComplete();
                        }
                    }));
                });
            } catch (Throwable throwable) {
                downstream.onError(throwable);
            }
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "scheduler");
        return create(downstream -> {
            ObserveOnObserver<T> observer = new ObserveOnObserver<>(downstream, scheduler);
            downstream.setDisposable(observer);
            observer.setUpstream(subscribe(observer));
        });
    }
}
