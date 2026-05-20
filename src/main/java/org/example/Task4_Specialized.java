package org.example;

import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Single;

public class Task4_Specialized {

    public static Single<String> getUserById(int id) {
        if (id > 0) {
            return Single.just("Користувач #" + id + ": Іван Франко");
        } else {
            return Single.error(new IllegalArgumentException("ID не може бути від'ємним або нульовим"));
        }
    }

    public static Maybe<String> findInCache(String key) {
        if ("user:1".equals(key)) return Maybe.just("{'name':'Леся', 'age':28}");
        if ("user:2".equals(key)) return Maybe.empty();
        if ("user:error".equals(key)) return Maybe.error(new RuntimeException("Redis недоступний"));
        return Maybe.empty();
    }

    static Completable validateInput() {
        return Completable.fromAction(() -> System.out.println("[ПОШУК] Перевірка даних...\n(+) Дані валідні"));
    }
    static Completable saveToDatabase() {
        return Completable.fromAction(() -> System.out.println("[DB] Збереження в БД...\n(+) Збережено"));
    }
    static Single<String> generateToken() {
        return Single.just("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.demo");
    }

    public static void main(String[] args) {
        System.out.println(" 4.1.");

        getUserById(42).subscribe(
                res -> System.out.println("(+) Знайдено: " + res),
                err -> System.out.println("(-) Помилка: " + err.getMessage())
        );
        getUserById(-1).subscribe(
                res -> System.out.println("(+) Знайдено: " + res),
                err -> System.out.println("(-) Помилка: " + err.getMessage())
        );

        System.out.println("\n 4.2.");

        System.out.println(" Частина А");
        findInCache("user:1").defaultIfEmpty("Завантажено з БД")
                .subscribe(res -> System.out.println("[КЕШ (+)] Знайдено: " + res), err -> {});

        findInCache("user:2").defaultIfEmpty("Завантажено з БД")
                .subscribe(res -> System.out.println("[КЕШ (-)] Кеш-міс. Значення: " + res), err -> {});

        findInCache("user:error").defaultIfEmpty("Завантажено з БД")
                .subscribe(
                        res -> {},
                        err -> System.out.println("[КЕШ (!)] Помилка: " + err.getMessage())
                );


        System.out.println("\n Частина B");
        validateInput()
                .andThen(saveToDatabase())
                .andThen(generateToken())
                .subscribe(
                        token -> System.out.println("[ТОКЕН] Токен: " + token + "\n(+) Реєстрацію завершено успішно!"),
                        err -> System.out.println("Помилка: " + err.getMessage())
                );
    }
}