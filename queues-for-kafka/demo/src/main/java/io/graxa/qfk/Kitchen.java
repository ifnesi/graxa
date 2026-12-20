package io.graxa.qfk;

/** What the waiter and the chefs share: the orders topic, the chefs' share group and the broker. */
final class Kitchen {
    static final String ORDERS = "qfk.orders";
    static final String CHEFS = "qfk-chefs";

    private Kitchen() {}

    static String bootstrap() {
        return System.getenv().getOrDefault("BOOTSTRAP", "localhost:9192");
    }
}
