package ru.vadim.rxjava;

/** Factory callback used by {@link Observable#create(OnSubscribe)}. */
@FunctionalInterface
public interface OnSubscribe<T> {
    void subscribe(Emitter<T> emitter) throws Exception;
}
