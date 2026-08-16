package ru.vadim.rxjava;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Small executable example of the implemented operators and schedulers. */
public final class Demo {
    private Demo() {
    }

    public static void main(String[] args) {
        CountDownLatch finished = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).map(number -> number * 2)
                .filter(number -> number >= 4)
                .flatMap(number -> Observable.<String>create(inner -> {
                    inner.onNext("value=" + number);
                    inner.onComplete();
                }))
                .subscribeOn(new IOThreadScheduler())
                .observeOn(new SingleThreadScheduler())
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(String item) {
                        System.out.printf("%s on %s%n", item, Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        throwable.printStackTrace();
                        finished.countDown();
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("Completed");
                        finished.countDown();
                    }
                });

        try {
            if (!finished.await(3, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Demo did not finish within 3 seconds");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Demo interrupted", exception);
        }
    }
}
