package org.example;

import io.reactivex.rxjava3.core.Observable;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Task7_ErrorHandling {

    public static void main(String[] args) throws InterruptedException {

        System.out.println(" 7.1.");

        Observable<String> currencyService = Observable.create(emitter -> {
            emitter.onNext("USD -> UAH: 41.50");
            emitter.onNext("EUR -> UAH: 44.20");
            emitter.onError(new RuntimeException("Сервіс тимчасово недоступний"));
            emitter.onNext("GBP -> UAH: 52.10");
        });

        System.out.println(" Сценарій А");
        currencyService
                .onErrorReturnItem("Використовується кешований курс: USD -> UAH: 41.00")
                .subscribe(System.out::println);

        System.out.println("\n Сценарій B");
        currencyService
                .onErrorResumeNext(error -> Observable.just("JPY -> UAH: 0.27", "PLN -> UAH: 10.30"))
                .subscribe(System.out::println);

        System.out.println("\n 7.2.");

        AtomicInteger attemptCount = new AtomicInteger(0);
        Observable<String> unstableApiCall = Observable.create(emitter -> {
            int attempt = attemptCount.incrementAndGet();
            System.out.println("[ПОВТОР] Спроба #" + attempt);
            if (attempt < 4) {
                emitter.onError(new IOException("Connection timeout"));
            } else {
                emitter.onNext("(+) Відповідь API: {status: 'ok', data: [...]}");
                emitter.onComplete();
            }
        });

        unstableApiCall
                .retryWhen(errors -> errors
                        .zipWith(Observable.range(1, 4), (error, retryCount) -> retryCount)
                        .flatMap(retryCount -> {
                            long delay = (long) Math.pow(2, retryCount - 1);
                            System.out.println("Очікуємо " + delay + " сек перед повтором...");
                            return Observable.timer(delay, TimeUnit.SECONDS);
                        })
                )
                .blockingSubscribe(
                        System.out::println,
                        err -> System.out.println("Остаточна помилка: " + err.getMessage())
                );
    }
}
