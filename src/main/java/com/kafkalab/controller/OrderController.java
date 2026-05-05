package com.kafkalab.controller;

import com.kafkalab.model.Order;
import com.kafkalab.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * REST API that drives the Kafka pipeline demo.
 *
 * BASE URL: http://localhost:8080/api/orders
 *
 *   POST /            → place a full order (JSON body)
 *   POST /quick       → quick single-item order via query params
 *   POST /sync        → synchronous send (waits for broker ack)
 *   POST /burst       → send N orders rapidly to observe parallelism
 *   POST /fail        → trigger intentional failure to demo the DLT
 *   GET  /stats       → producer statistics
 *
 * Exception handling is centralized in GlobalExceptionHandler.
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    /**
     * Places a custom order from a full JSON body.
     *
     * Example request:
     * {
     *   "customerId": "CUST-001",
     *   "customerName": "Alice Mutoni",
     *   "region": "AFRICA",
     *   "items": [
     *     { "productId": "P001", "productName": "Laptop Pro", "quantity": 1, "price": 999.99 }
     *   ]
     * }
     *
     * KAFKA BEHAVIOR: customerId becomes the message key.
     * All orders from CUST-001 land on the same partition → preserved ordering.
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> placeOrder(@Valid @RequestBody Order orderRequest) {
        log.info("[API] POST /api/orders — customer: {}", orderRequest.getCustomerId());

        Order order = Order.newOrder(
                orderRequest.getCustomerId(),
                orderRequest.getCustomerName() != null ? orderRequest.getCustomerName() : orderRequest.getCustomerId(),
                orderRequest.getItems(),
                orderRequest.getRegion() != null ? orderRequest.getRegion() : "AFRICA"
        );

        orderService.placeOrder(order);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "message", "Order placed and published to Kafka",
                "orderId", order.getId(),
                "customerId", order.getCustomerId(),
                "tip", "Check the logs for the partition and offset details"
        ));
    }

    /**
     * Quick single-item order via query params — great for curl / browser testing.
     *
     * Usage: POST /api/orders/quick?customerId=CUST-001&product=Laptop&amount=999
     */
    @PostMapping("/quick")
    public ResponseEntity<Map<String, Object>> placeQuickOrder(
            @RequestParam String customerId,
            @RequestParam(defaultValue = "Test Product") String product,
            @RequestParam(defaultValue = "AFRICA") String region,
            @RequestParam(defaultValue = "99.99") BigDecimal amount) {

        log.info("[API] POST /api/orders/quick — customer: {}", customerId);

        Order order = Order.newOrder(
                customerId,
                "Customer " + customerId,
                List.of(Order.OrderItem.builder()
                        .productId("QUICK-001")
                        .productName(product)
                        .quantity(1)
                        .price(amount)
                        .build()),
                region
        );

        orderService.placeOrder(order);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "message", "Quick order published to Kafka",
                "orderId", order.getId(),
                "tip", "Watch the terminal logs for partition and offset details"
        ));
    }

    /**
     * Places an order using a synchronous Kafka send.
     *
     * The response is only sent AFTER the broker confirms the message was stored.
     * Compare with POST /quick (async): that returns immediately.
     *
     * Use sync sends for critical operations where confirmation matters more
     * than latency (e.g., financial transactions, compliance events).
     */
    @PostMapping("/sync")
    public ResponseEntity<Map<String, Object>> placeOrderSync(
            @RequestParam String customerId,
            @RequestParam(defaultValue = "Sync Test Product") String product,
            @RequestParam(defaultValue = "AFRICA") String region) {

        log.info("[API] POST /api/orders/sync — synchronous send for customer: {}", customerId);

        Order order = Order.newOrder(
                customerId,
                "Customer " + customerId,
                List.of(Order.OrderItem.builder()
                        .productId("SYNC-001")
                        .productName(product)
                        .quantity(1)
                        .price(BigDecimal.valueOf(149.99))
                        .build()),
                region
        );

        orderService.placeOrderSync(order);

        return ResponseEntity.ok(Map.of(
                "message", "Order confirmed by Kafka broker (synchronous send)",
                "orderId", order.getId(),
                "note", "This endpoint waited for broker confirmation before responding"
        ));
    }

    /**
     * Sends N orders in rapid succession for the same customer.
     *
     * WHAT TO OBSERVE:
     *   Same customerId  → all messages land on the same partition (ordered)
     *   Different IDs    → messages distribute across partitions (parallel)
     *
     * Try: POST /api/orders/burst?count=9&customerId=CUST-BURST
     *   → 9 orders, all on the same partition, processed in order.
     */
    @PostMapping("/burst")
    public ResponseEntity<Map<String, Object>> simulateBurst(
            @RequestParam(defaultValue = "6") int count,
            @RequestParam(defaultValue = "CUST-BURST") String customerId) {

        log.info("[API] POST /api/orders/burst — {} orders for customer: {}", count, customerId);

        int sent = orderService.simulateOrderBurst(count, customerId);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "message", "Order burst published to Kafka",
                "ordersSent", sent,
                "customerId", customerId,
                "tip", "All orders from the same customerId land on the same partition — check Kafka UI"
        ));
    }

    /**
     * Sends an order that will FAIL processing on purpose, demonstrating the DLT flow.
     *
     * WHAT HAPPENS:
     *   1. Order published to "orders" topic
     *   2. WarehouseConsumer receives it
     *   3. Processing fails (CUST-FAIL triggers a simulated error)
     *   4. Spring Kafka retries 3 times with 2-second delays
     *   5. After all retries fail → message sent to "orders.DLT"
     *   6. DLT consumer logs the failed message and its failure metadata
     *
     * Check: Kafka UI → orders.DLT → Messages (appears after ~8 seconds)
     */
    @PostMapping("/fail")
    public ResponseEntity<Map<String, Object>> triggerFailure() {
        log.info("[API] POST /api/orders/fail — triggering intentional failure for DLT demo");

        Order order = Order.newOrder(
                "CUST-FAIL",
                "Failing Customer",
                List.of(Order.OrderItem.builder()
                        .productId("FAIL-001")
                        .productName("Doomed Product")
                        .quantity(1)
                        .price(BigDecimal.ONE)
                        .build()),
                "AFRICA"
        );

        orderService.placeOrder(order);

        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "message", "Order with CUST-FAIL published — it will fail after 3 retries then land in orders.DLT",
                "orderId", order.getId(),
                "tip", "Wait ~8 seconds then check orders.DLT in Kafka UI"
        ));
    }

    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getStats() {
        return ResponseEntity.ok(orderService.getStats());
    }
}
