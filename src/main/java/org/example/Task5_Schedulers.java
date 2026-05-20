package org.example;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.schedulers.Schedulers;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class Task5_Schedulers {

    record ServiceCall(String serviceName, int delayMs) {}

    public static void main(String[] args) {

        System.out.println(" 5.1.");
        Observable<String> images = Observable.just("photo_1.jpg", "photo_2.jpg", "photo_3.jpg");

        images
                .observeOn(Schedulers.io())
                .map(img -> {
                    Thread.sleep(1000);
                    System.out.printf("[%s] \t[ЗАВАНТ] Завантаження: %s\n", Thread.currentThread().getName(), img);
                    return img;
                })
                .observeOn(Schedulers.computation())
                .map(img -> {
                    Thread.sleep(500);
                    System.out.printf("[%s] [СТИСК] Стиснення: %s\n", Thread.currentThread().getName(), img);
                    return img;
                })
                .observeOn(Schedulers.trampoline())
                .map(img -> {
                    System.out.printf("[main-like] \t[ФОТО] Відображення: %s\n", img);
                    return img;
                })
                .blockingSubscribe();


        System.out.println("\n 5.2.");
        List<ServiceCall> services = Arrays.asList(
                new ServiceCall("UserService", 800),
                new ServiceCall("OrderService", 1200),
                new ServiceCall("RecommendationsService", 600)
        );

        System.out.println(" Частина А");
        long startA = System.currentTimeMillis();
        Observable.fromIterable(services)
                .concatMap(srv -> Observable.just(srv)
                        .delay(srv.delayMs(), TimeUnit.MILLISECONDS)
                        .map(s -> "(+) " + s.serviceName() + " відповів за " + s.delayMs() + " мс"))
                .blockingSubscribe(System.out::println);
        long endA = System.currentTimeMillis();
        System.out.println("Загальний час (послідовно): ~" + (endA - startA) + " мс");


        System.out.println("\n--- Частина В (Паралельно через flatMap) ---");
        long startB = System.currentTimeMillis();
        Observable.fromIterable(services)
                .flatMap(srv -> Observable.just(srv)
                        .subscribeOn(Schedulers.io())
                        .delay(srv.delayMs(), TimeUnit.MILLISECONDS)
                        .map(s -> "[" + Thread.currentThread().getName() + "] (+) " + s.serviceName() + " відповів за " + s.delayMs() + " мс"))
                .blockingSubscribe(System.out::println);
        long endB = System.currentTimeMillis();
        System.out.println("Загальний час (паралельно): ~" + (endB - startB) + " мс");
    }
}
