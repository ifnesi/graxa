package io.graxa.qfk;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;
import java.util.Random;
import java.util.Scanner;

/** Sends an order to the kitchen each time you press ENTER. */
public final class Waiter {
    private Waiter() {}

    public static void main(String[] args) throws Exception {
        Map<String, Object> settings = Map.of("bootstrap.servers", Kitchen.bootstrap());
        var random = new Random();
        try (var producer = new KafkaProducer<>(settings, new StringSerializer(), new StringSerializer());
             var input = new Scanner(System.in)) {
            System.out.printf("Waiter: orders go to %s.%n%n", Kitchen.ORDERS);
            while (true) {
                System.out.print("Press ENTER to send an order (Ctrl+C to quit)... ");
                if (!input.hasNextLine()) return;
                input.nextLine();
                String id = "%04d".formatted(random.nextInt(10_000));
                var sent = producer.send(new ProducerRecord<>(Kitchen.ORDERS, id, "Order #" + id)).get();
                System.out.printf("Sent Order #%s (partition %d, offset %d)%n%n", id, sent.partition(), sent.offset());
            }
        }
    }
}
