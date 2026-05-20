package org.example;

import io.reactivex.rxjava3.core.Observable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class Task1_Paradigms {

    enum Status { DELIVERED, PENDING, CANCELLED }
    record Order(String id, Status status, double amount) {}

    public static void main(String[] args) {
        System.out.println(" 1.1.");
        List<Order> orders = Arrays.asList(
                new Order("0-001", Status.DELIVERED, 1500.00),
                new Order("0-002", Status.PENDING, 300.00),
                new Order("0-003", Status.CANCELLED, 75.00),
                new Order("0-004", Status.DELIVERED, 2200.00),
                new Order("0-005", Status.PENDING, 450.00),
                new Order("0-006", Status.DELIVERED, 980.00)
        );

        long count = orders.stream()
                .filter(order -> order.status() == Status.DELIVERED)
                .count();

        double totalDelivered = orders.stream()
                .filter(order -> order.status() == Status.DELIVERED)
                .mapToDouble(Order::amount)
                .sum();

        System.out.println("Виконаних замовлень: " + count);
        System.out.println("Загальна сума: " + totalDelivered);

        System.out.println("\n 1.2.");
        List<String> cities = Arrays.asList(
                "Київ", "Харків", "Одеса", "Дніпро", "Запоріжжя",
                "Кривий Ріг", "Миколаїв", "Херсон", "Кропивницький",
                "Черкаси", "Суми", "Хмельницький", "Чернівці", "Каховка"
        );

        System.out.println(" 1. Імперативний");
        List<String> result = new ArrayList<>();
        for (String city : cities) {
            if (city.startsWith("К")) result.add(city.toUpperCase());
        }
        Collections.sort(result);
        for (String c : result) System.out.println(c);

        System.out.println("\n 2. Функціональний");
        cities.stream()
                .filter(c -> c.startsWith("К"))
                .map(String::toUpperCase)
                .sorted()
                .forEach(System.out::println);

        System.out.println("\n 3. Реактивний");
        Observable.fromIterable(cities)
                .filter(c -> c.startsWith("К"))
                .map(String::toUpperCase)
                .sorted()
                .subscribe(System.out::println);
    }
}
