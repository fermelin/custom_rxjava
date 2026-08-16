package ru.vadim.rxjava;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ObservableBasicsTest {

    @Test
    void createDeliversItemsAndCompletes() {
        List<Integer> items = new ArrayList<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicReference<Boolean> completed = new AtomicReference<>(false);

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        }).subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                items.add(item);
            }

            @Override
            public void onError(Throwable throwable) {
                error.set(throwable);
            }

            @Override
            public void onComplete() {
                completed.set(true);
            }
        });

        assertEquals(List.of(1, 2), items);
        assertNull(error.get());
        assertEquals(true, completed.get());
    }

    @Test
    void errorStopsFurtherSignals() {
        List<String> signals = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onError(new IllegalStateException("boom"));
            emitter.onNext(2);
            emitter.onComplete();
        }).subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                signals.add("next:" + item);
            }

            @Override
            public void onError(Throwable throwable) {
                signals.add("error:" + throwable.getMessage());
            }

            @Override
            public void onComplete() {
                signals.add("complete");
            }
        });

        assertEquals(List.of("next:1", "error:boom"), signals);
    }
}
