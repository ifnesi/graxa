package io.graxa.dlq;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.function.Function;
import java.util.function.Supplier;

@Component
class ConsumerPool {
    private final Supplier<Consumer<byte[], byte[]>> factory;
    private final ArrayDeque<Consumer<byte[], byte[]>> idle = new ArrayDeque<>();
    private final int size;
    private int borrowed;
    private boolean closed;

    @Autowired ConsumerPool(DlqProperties config) {
        this(config.ui().consumerPoolSize(), () -> KafkaClients.consumer());
    }

    ConsumerPool(int size, Supplier<Consumer<byte[], byte[]>> factory) {
        this.size = size;
        this.factory = factory;
        try {
            for (int i = 0; i < size; i++) idle.add(factory.get());
        } catch (RuntimeException failure) {
            close();
            throw failure;
        }
    }

    private synchronized Consumer<byte[], byte[]> borrow() {
        while (!closed && borrowed == size) {
            try {
                wait();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for a DLQ consumer", interrupted);
            }
        }
        if (closed) throw new IllegalStateException("DLQ consumer pool is closed");
        // A failed consumer leaves a vacant slot. Retry construction on demand.
        var consumer = idle.size() + borrowed < size ? factory.get() : idle.removeFirst();
        borrowed++;
        return consumer;
    }

    <T> T use(Function<Consumer<byte[], byte[]>, T> read) {
        var consumer = borrow();
        boolean reusable = false;
        try {
            T result = read.apply(consumer);
            consumer.unsubscribe();
            reusable = true;
            return result;
        } finally {
            synchronized (this) {
                borrowed--;
                notifyAll();
                // Prefer the warm connection on the next request.
                if (reusable && !closed) idle.addFirst(consumer);
                else reusable = false;
            }
            if (!reusable) consumer.close();
        }
    }

    @PreDestroy synchronized void close() {
        closed = true;
        notifyAll();
        while (!idle.isEmpty()) idle.removeFirst().close();
    }
}
