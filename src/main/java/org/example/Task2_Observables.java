package org.example;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.observables.ConnectableObservable;

public class Task2_Observables {
    public static void main(String[] args) throws InterruptedException {

        System.out.println(" 2.1.");
        Observable<String> atm = Observable.create(emitter -> {
            emitter.onNext("Вставте картку");
            emitter.onNext("Введіть PIN-код");
            emitter.onNext("Оберіть суму: 500 грн");
            emitter.onNext("Видача готівки...");
            emitter.onNext("Дякуємо! Заберіть картку");
            emitter.onComplete();
        });

        atm.subscribe(new Observer<String>() {
            @Override
            public void onSubscribe(Disposable d) {
                System.out.println("[БАНКОМАТ] Сесію розпочато");
            }
            @Override
            public void onNext(String msg) {
                System.out.println(">> " + msg);
            }
            @Override
            public void onError(Throwable e) {
                System.out.println("[БАНКОМАТ] Помилка: " + e.getMessage());
            }
            @Override
            public void onComplete() {
                System.out.println("[БАНКОМАТ] Сесію завершено");
            }
        });

        System.out.println("\n 2.2.");
        Observable<String> coldMatches = Observable.just(
                "Динамо 2:1 Шахтар", "Шахтар 3:0 Металіст",
                "Зоря 1:1 Ворскла", "Дніпро 2:0 Рух", "Колос 0:1 Кривбас"
        );

        System.out.println(" Частина А");
        coldMatches.subscribe(m -> System.out.println("Підписник 1: " + m));
        coldMatches.subscribe(m -> System.out.println("Підписник 2: " + m)); // Отримує ВСЕ з початку

        System.out.println("\n Частина B");
        ConnectableObservable<String> hotMatches = coldMatches.publish();

        hotMatches.subscribe(m -> System.out.println("Гарячий Підписник 1 (встиг): " + m));

        hotMatches.connect();
        Thread.sleep(2000);

        hotMatches.subscribe(m -> System.out.println("Гарячий Підписник 2 (запізнився): " + m));
        System.out.println("(Гарячий Підписник 2 нічого не отримав, бо пропустив трансляцію)");
    }
}
