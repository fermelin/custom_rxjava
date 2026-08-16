# Custom RxJava

Учебная реализация базовых идей RxJava на Java 21. Проект не использует
внешнюю зависимость RxJava и не реализует backpressure: он предназначен для
демонстрации Observer pattern, операторов и управления потоками выполнения.

## Сборка и запуск

```bash
mvn test
mvn -q compile
java -cp target/classes ru.vadim.rxjava.Demo
```

Для второго запуска можно также запустить класс `Demo` из IDE.

## Архитектура

- `Observable<T>` хранит функцию `OnSubscribe<T>`. Метод `create` создаёт
  источник, а `subscribe` подключает `Observer` и возвращает `Disposable`.
- `Emitter<T>` передаётся источнику. Он отправляет `onNext`, `onError` и
  `onComplete`, проверяет отмену через `isDisposed` и позволяет оператору
  связать upstream-подписку через `setDisposable`.
- `SafeEmitter` — внутренняя граница подписки. Он сериализует уведомления,
  пропускает события после отмены или terminal-сигнала и освобождает upstream.
- `map` и `filter` оборачивают upstream-наблюдатель. Исключение mapper или
  predicate становится `onError`.
- `flatMap` создаёт подписку для каждого внутреннего `Observable` и объединяет
  их события. Он завершает downstream только после завершения исходного и всех
  inner-источников; первая ошибка отменяет все активные подписки.
- `Disposable` отменяет подписку. Асинхронный источник должен проверять
  `Emitter.isDisposed()` перед длительной работой или отправкой новых событий.

## Schedulers

`Scheduler` имеет единственный метод `execute(Runnable)`.

| Реализация | Основа | Когда применять |
| --- | --- | --- |
| `IOThreadScheduler` | cached thread pool | Короткие блокирующие I/O-операции: сеть, файлы, БД. |
| `ComputationScheduler` | fixed thread pool по числу CPU | CPU-bound вычисления без блокировок. |
| `SingleThreadScheduler` | один поток | Последовательная обработка и доступ к состоянию. |

Все потоки daemon, поэтому они не удерживают JVM после завершения приложения.

- `subscribeOn(scheduler)` планирует upstream-подписку: код источника запускается
  на указанном Scheduler.
- `observeOn(scheduler)` ставит уведомления в очередь и запускает один drain-task
  на Scheduler. Это сохраняет порядок уведомлений и не вызывает downstream
  одновременно из нескольких потоков.

## Пример

```java
Observable.<Integer>create(emitter -> {
    emitter.onNext(1);
    emitter.onNext(2);
    emitter.onComplete();
}).map(number -> number * 10)
  .filter(number -> number >= 20)
  .subscribeOn(new IOThreadScheduler())
  .observeOn(new SingleThreadScheduler())
  .subscribe(new Observer<>() {
      public void onNext(Integer item) { System.out.println(item); }
      public void onError(Throwable error) { error.printStackTrace(); }
      public void onComplete() { System.out.println("done"); }
  });
```

Полный пример, включая `flatMap`, находится в `ru.vadim.rxjava.Demo`.

## Тестирование

Unit-тесты JUnit 5 проверяют:

- доставку элементов, завершение и terminal-семантику ошибок;
- `map`, `filter`, `flatMap`, ошибки mapper и inner-источника;
- отмену подписки через `Disposable`;
- выполнение трёх Scheduler в ожидаемых типах потоков;
- `subscribeOn`, упорядоченный `observeOn` и конкурентные inner-потоки
  `flatMap` с `CountDownLatch` и ограниченными таймаутами.
