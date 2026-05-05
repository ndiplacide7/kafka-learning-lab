package com.kafkalab.service;

import com.kafkalab.model.Order;
import com.kafkalab.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Business logic layer between the REST controller and the Kafka producer.
 *
 * Standard Spring layered architecture:
 *   Controller → Service → Producer → Kafka
 *
 * The service owns business rules (validation, enrichment) and basic
 * in-memory stats tracking for the demo. In production these would live
 * in a persistent store.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderProducer orderProducer;

    private final AtomicInteger totalOrdersSent = new AtomicInteger(0);
    private final Map<String, Integer> ordersByCustomer = new ConcurrentHashMap<>();

    public Order placeOrder(Order order) {
        log.info("[SERVICE] Placing order for customer: {}", order.getCustomerId());
        validateOrder(order);
        orderProducer.sendOrder(order);
        recordStats(order);
        return order;
    }

    /**
     * Synchronous variant — waits for broker acknowledgment before returning.
     * Use when the HTTP caller needs confirmation that Kafka received the message.
     */
    public Order placeOrderSync(Order order) {
        log.info("[SERVICE] Placing order synchronously for customer: {}", order.getCustomerId());
        validateOrder(order);
        orderProducer.sendOrderSync(order);
        recordStats(order);
        return order;
    }

    /**
     * Generates and publishes {@code count} orders in rapid succession.
     * Useful for load testing and observing how Kafka distributes messages
     * across partitions.
     */
    public int simulateOrderBurst(int count, String customerId) {
        log.info("[SERVICE] Simulating burst of {} orders for customer {}", count, customerId);

        String[] regions  = {"AFRICA", "EUROPE", "AMERICAS", "ASIA"};
        String[] products = {"Laptop", "Phone", "Tablet", "Monitor", "Keyboard"};

        for (int i = 0; i < count; i++) {
            Order order = Order.newOrder(
                    customerId,
                    "Customer " + customerId,
                    List.of(Order.OrderItem.builder()
                            .productId("PROD-" + (i + 1))
                            .productName(products[i % products.length] + " Pro " + (i + 1))
                            .quantity(1)
                            .price(BigDecimal.valueOf(100 + (long) i * 10))
                            .build()),
                    regions[i % regions.length]
            );
            orderProducer.sendOrder(order);

            // Small delay so messages are visibly distributed across partitions in logs.
            try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }

        totalOrdersSent.addAndGet(count);
        return count;
    }

    public Map<String, Object> getStats() {
        return Map.of(
                "totalOrdersSent", totalOrdersSent.get(),
                "ordersByCustomer", ordersByCustomer,
                "status", "active"
        );
    }

    private void validateOrder(Order order) {
        if (order.getCustomerId() == null || order.getCustomerId().isBlank()) {
            throw new IllegalArgumentException("customerId is required");
        }
        if (order.getItems() == null || order.getItems().isEmpty()) {
            throw new IllegalArgumentException("Order must have at least one item");
        }
    }

    private void recordStats(Order order) {
        totalOrdersSent.incrementAndGet();
        ordersByCustomer.merge(order.getCustomerId(), 1, Integer::sum);
    }
}
