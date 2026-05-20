package org.example;

import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.schedulers.Schedulers;

import java.util.concurrent.TimeUnit;

public class Task6_Backpressure {

    public static void main(String[] args) throws InterruptedException {

        System.out.println(" 6.1. ");
        Observable<String> keystrokes = Observable.create(emitter -> {
            String[] inputs = {"К", "Ки", "Киї", "Київ", "Київ ", "Київ К", "Київ Ки"};
            long[] delays = {50, 80, 120, 100, 400, 60, 350};

            for (int i = 0; i < inputs.length; i++) {
                Thread.sleep(delays[i]);
                emitter.onNext(inputs[i]);
            }
            emitter.onComplete();
        });
        keystrokes
                .debounce(300, TimeUnit.MILLISECONDS)
                .blockingSubscribe(res -> System.out.println("[ПОШУК] Запит до API: \"" + res + "\""));


        System.out.println("\n 6.2.");

        System.out.println(" Частина А");
        Observable<String> events = Observable.fromArray(
                "LOGIN:user1", "CLICK:btn_buy", "VIEW:product_42",
                "LOGIN:user2", "LOGOUT:user1", "CLICK:btn_cart",
                "VIEW:product_7", "LOGIN:user3", "CLICK:btn_pay",
                "LOGOUT:user2", "LOGIN:user4", "VIEW:product_1"
        );

        int[] batchCount = {1};
        events.buffer(5)
                .subscribe(
                        batch -> System.out.println("[DB] Batch INSERT #" + (batchCount[0]++) + ": " + batch),
                        err -> {},
                        () -> System.out.println("(+) Збережено подій: 12")
                );


        System.out.println("\n Частина В");
        int[] processed = {0};

        Flowable<Integer> fastProducer = Flowable.range(1, 1000);

        fastProducer
                .onBackpressureDrop()
                .observeOn(Schedulers.io(), false, 128)
                .doOnNext(i -> {
                    Thread.sleep(10);
                    processed[0]++;
                })
                .blockingSubscribe(
                        v -> {},
                        err -> {},
                        () -> {
                            System.out.println("[ЗВІТ] Оброблено: ~" + processed[0]);
                            System.out.println("[ЗВІТ] Відкинуто: ~" + (1000 - processed[0]));
                            System.out.println("(!) Стратегія DROP: частину елементів втрачено");
                        }
                );
    }
}