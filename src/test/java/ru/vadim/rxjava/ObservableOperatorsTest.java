package ru.vadim.rxjava;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableOperatorsTest {

    @Test
    void mapAndFilterTransformSequence() {
        RecordingObserver<String> observer = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).map(number -> number * 10)
                .filter(number -> number >= 20)
                .map(Object::toString)
                .subscribe(observer);

        assertEquals(List.of("20", "30"), observer.items);
        assertTrue(observer.completed);
    }

    @Test
    void mapperExceptionIsDeliveredToOnError() {
        RecordingObserver<Integer> observer = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> emitter.onNext(1))
                .<Integer>map(number -> {
                    throw new IllegalArgumentException("bad map");
                })
                .subscribe(observer);

        assertInstanceOf(IllegalArgumentException.class, observer.error.get());
        assertEquals("bad map", observer.error.get().getMessage());
        assertTrue(!observer.completed);
    }

    @Test
    void operatorErrorStopsCallingUserFunctionForLaterSynchronousItems() {
        AtomicInteger mapperCalls = new AtomicInteger();
        AtomicInteger predicateCalls = new AtomicInteger();
        RecordingObserver<Integer> mapObserver = new RecordingObserver<>();
        RecordingObserver<Integer> filterObserver = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
        }).<Integer>map(item -> {
            mapperCalls.incrementAndGet();
            throw new IllegalArgumentException("map failure");
        }).subscribe(mapObserver);

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
        }).filter(item -> {
            predicateCalls.incrementAndGet();
            throw new IllegalArgumentException("filter failure");
        }).subscribe(filterObserver);

        assertEquals(1, mapperCalls.get());
        assertEquals(1, predicateCalls.get());
        assertInstanceOf(IllegalArgumentException.class, mapObserver.error.get());
        assertInstanceOf(IllegalArgumentException.class, filterObserver.error.get());
    }

    @Test
    void flatMapMergesInnerObservablesBeforeCompleting() {
        RecordingObserver<Integer> observer = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        }).flatMap(number -> Observable.<Integer>create(inner -> {
            inner.onNext(number);
            inner.onNext(number * 10);
            inner.onComplete();
        })).subscribe(observer);

        assertEquals(List.of(1, 10, 2, 20), observer.items);
        assertTrue(observer.completed);
    }

    @Test
    void flatMapInnerErrorTerminatesSequence() {
        RecordingObserver<Integer> observer = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
        }).flatMap(number -> Observable.<Integer>create(inner -> inner.onError(new IllegalStateException("inner"))))
                .subscribe(observer);

        assertInstanceOf(IllegalStateException.class, observer.error.get());
        assertEquals("inner", observer.error.get().getMessage());
        assertTrue(!observer.completed);
    }

    @Test
    void flatMapMapperExceptionIsDeliveredToOnError() {
        RecordingObserver<Integer> observer = new RecordingObserver<>();

        Observable.<Integer>create(emitter -> emitter.onNext(1))
                .<Integer>flatMap(item -> {
                    throw new IllegalArgumentException("bad flatMap");
                })
                .subscribe(observer);

        assertInstanceOf(IllegalArgumentException.class, observer.error.get());
        assertEquals("bad flatMap", observer.error.get().getMessage());
        assertTrue(!observer.completed);
    }

    @Test
    void disposeSuppressesSignalsFromCooperativeSource() {
        AtomicReference<Emitter<Integer>> emitterRef = new AtomicReference<>();
        RecordingObserver<Integer> observer = new RecordingObserver<>();

        Disposable disposable = Observable.<Integer>create(emitter -> emitterRef.set(emitter)).subscribe(observer);
        disposable.dispose();
        emitterRef.get().onNext(1);
        emitterRef.get().onComplete();

        assertEquals(List.of(), observer.items);
        assertTrue(!observer.completed);
        assertTrue(disposable.isDisposed());
    }

    static final class RecordingObserver<T> implements Observer<T> {
        final List<T> items = new ArrayList<>();
        final AtomicReference<Throwable> error = new AtomicReference<>();
        boolean completed;

        @Override
        public void onNext(T item) {
            items.add(item);
        }

        @Override
        public void onError(Throwable throwable) {
            error.set(throwable);
        }

        @Override
        public void onComplete() {
            completed = true;
        }
    }
}
