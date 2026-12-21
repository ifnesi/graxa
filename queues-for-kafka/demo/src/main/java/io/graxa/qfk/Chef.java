package io.graxa.qfk;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Scanner;

/**
 * A member of the chefs' share group: it takes one order at a time and asks you what to do with it.
 * Run two chefs to see each order go to only one of them.
 */
public final class Chef {
    private Chef() {}

    /** Asks until the answer is A, R or E; null when the input ends. */
    private static AcknowledgeType ask(Scanner input) {
        while (true) {
            System.out.print("[A]ccept, [R]eject or R[e]lease? ");
            if (!input.hasNextLine()) return null;
            switch (input.nextLine().trim().toUpperCase(Locale.ROOT)) {
                case "A" -> { return AcknowledgeType.ACCEPT; }
                case "R" -> { return AcknowledgeType.REJECT; }
                case "E" -> { return AcknowledgeType.RELEASE; }
                default -> System.out.println("Type A, R or E.");
            }
        }
    }

    public static void main(String[] args) {
        String name = args.length > 0 ? args[0] : "Chef";
        Map<String, Object> settings = Map.of(
                "bootstrap.servers", Kitchen.bootstrap(),
                "group.id", Kitchen.CHEFS,
                "share.acknowledgement.mode", "explicit",
                "max.poll.records", 1);
        try (var consumer = new KafkaShareConsumer<>(settings, new StringDeserializer(), new StringDeserializer());
             var input = new Scanner(System.in)) {
            consumer.subscribe(List.of(Kitchen.ORDERS));
            System.out.printf("%s takes orders from %s (share group %s).%n%n", name, Kitchen.ORDERS, Kitchen.CHEFS);
            boolean warned = false;
            while (true) {
                // max.poll.records=1 is a hint: a poll can return a whole batch, such as two re-driven orders
                // written in one transaction, and explicit mode needs every one acknowledged before the next poll.
                var orders = consumer.poll(Duration.ofSeconds(1));
                if (orders.isEmpty()) continue;
                // The broker locks the whole batch before it reaches us, so one estimate for all its orders.
                // The broker can reject a late answer, but on the last delivery it can also dead-letter the
                // order at expiry and ignore the answer without an error: past the estimate, never say saved.
                long polled = System.nanoTime();
                Optional<Integer> lock = consumer.acquisitionLockTimeoutMs();
                if (lock.isEmpty() && !warned) {
                    System.out.println("The record lock is unknown, so any answer to this batch may not be saved.");
                    warned = true;
                }
                long deadline = polled + Duration.ofMillis(lock.orElse(0)).toNanos();   // unused when unknown
                for (var order : orders) {
                    System.out.printf("%s got %s (partition %d, offset %d, delivery %d)%n", name, order.value(),
                            order.partition(), order.offset(), order.deliveryCount().orElse((short) 0));
                    var answer = ask(input);
                    if (answer == null) return;
                    consumer.acknowledge(order, answer);
                    // A slow answer can outlive the record lock, also for the later orders of a batch.
                    var error = consumer.commitSync().values().stream().flatMap(Optional::stream).findFirst();
                    if (error.isPresent()) {
                        String message = Objects.toString(error.get().getMessage(), error.get().getClass().getSimpleName());
                        System.out.printf("Not saved: %s If the lock expired, the order went back to the queue,"
                                + " or to the dead-letter queue on its last delivery.%n%n",
                                message.endsWith(".") ? message : message + ".");
                        continue;
                    }
                    if (lock.isEmpty() || System.nanoTime() - deadline >= 0) {
                        System.out.printf("%s: the answer may not have been saved. The order may be back in the queue,"
                                + " or in the dead-letter queue on its last delivery.%n%n",
                                lock.map(ms -> "The estimated " + ms / 1000 + " s lock has expired").orElse("The lock is unknown"));
                        continue;
                    }
                    System.out.println(switch (answer) {
                        case REJECT -> "Rejected: the broker sends it to the dead-letter queue.";
                        case RELEASE -> "Released: back in the queue for any chef (the broker dead-letters it at the delivery limit).";
                        default -> "Accepted: being prepared.";
                    });
                    System.out.println();
                }
            }
        }
    }
}
