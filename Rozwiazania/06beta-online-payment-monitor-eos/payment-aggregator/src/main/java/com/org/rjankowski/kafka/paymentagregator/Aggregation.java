package com.org.rjankowski.kafka.paymentagregator;

/**
 * Agregat dla jednego klienta: ilość transakcji i suma wartości.
 * Niezmienny (record) - dzięki temu kopia robocza w transakcji nie zmienia stanu "zatwierdzonego".
 */
public record Aggregation(long quantity, double sumValue) {

    static final Aggregation EMPTY = new Aggregation(0, 0);

    Aggregation add(double value) {
        return new Aggregation(quantity + 1, sumValue + value);
    }
}
