package org.example;

import io.reactivex.rxjava3.core.Observable;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

public class Task3_Operators {

    record Product(String name, double priceUsd) {}
    record FoodOrder(String orderId, List<String> items) {}

    public static void main(String[] args) {
        System.out.println(" 3.1.");
        List<Product> products = Arrays.asList(
                new Product("Навушники Sony", 49.99),
                new Product("Клавіатура Logitech", 129.00),
                new Product("Монітор LG 27\"", 399.00),
                new Product("USB-хаб Anker", 35.00),
                new Product("Веб-камера Logitech", 149.00),
                new Product("Килимок для миші", 18.00),
                new Product("SSD Samsung 1TB", 110.00)
        );

        Observable.fromIterable(products)
                .filter(p -> p.priceUsd() > 100)
                .map(p -> String.format(Locale.US, "%s -- %.2f грн (є в наявності)", p.name(), p.priceUsd() * 41.5))
                .subscribe(System.out::println);


        System.out.println("\n 3.2.");
        List<FoodOrder> orders = Arrays.asList(
                new FoodOrder("ZAM-01", Arrays.asList("Піца Маргарита", "Кола 0.5л")),
                new FoodOrder("ZAM-02", Arrays.asList("Борщ", "Вареники", "Компот")),
                new FoodOrder("ZAM-03", Arrays.asList("Суші-сет 20шт", "Місо-суп"))
        );

        System.out.println(" Частина А");
        Observable.fromIterable(orders)
                .flatMap(order -> Observable.fromIterable(order.items()))
                .subscribe(item -> System.out.println(">> " + item));

        System.out.println("\n Частина B");

        System.out.println("[flatMap] :");
        Observable.fromIterable(orders)
                .flatMap(order -> Observable.timer(500, TimeUnit.MILLISECONDS)
                        .flatMap(tick -> Observable.fromIterable(order.items())))
                .blockingSubscribe(item -> System.out.println("flatMap >> " + item));

        System.out.println("\n[concatMap] :");
        Observable.fromIterable(orders)
                .concatMap(order -> Observable.timer(500, TimeUnit.MILLISECONDS)
                        .flatMap(tick -> Observable.fromIterable(order.items())))
                .blockingSubscribe(item -> System.out.println("concatMap >> " + item));
    }
}
