package com.kafkalab.consumer;

import com.kafkalab.exception.OrderProcessingException;
import com.kafkalab.model.Order;
import com.kafkalab.model.OrderStatus;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Processes orders for the warehouse/inventory system.
 *
 * KAFKA CONCEPT — The Consumer & @KafkaListener:
 *   A consumer subscribes to a topic and receives messages.
 *   @KafkaListener:
 *     1. Creates a Kafka consumer behind the scenes
 *     2. Subscribes to the specified topic(s)
 *     3. Dispatches each message to the annotated method
 *     4. Manages threading (one thread per partition in our setup)
 *
 * KAFKA CONCEPT — Consumer Group Isolation:
 *   This consumer belongs to group "warehouse-service".
 *   NotificationConsumer belongs to group "notification-service".
 *   Both groups receive ALL messages from the "orders" topic independently,
 *   each maintaining its own offset. One group's speed does not affect the other.
 *
 * KAFKA CONCEPT — Manual Acknowledgment:
 *   With ack-mode MANUAL_IMMEDIATE, we decide when to advance the offset.
 *   Workflow:
 *     1. Kafka delivers the message
 *     2. We process it
 *     3. We call ack.acknowledge() → Kafka records offset + 1
 *   If the app crashes before step 3, the message is redelivered on restart.
 *   Always design processing to be idempotent (safe to run twice), using
 *   order.getId() as a deduplication key.
 */
@Slf4j
@Service
public class WarehouseConsumer {

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    @KafkaListener(
            topics = "${kafka.topics.orders}",
            groupId = "${kafka.consumer-groups.warehouse}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void processOrder(
            @Payload Order order,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_KEY) String messageKey,
            Acknowledgment ack,
            ConsumerRecord<String, Order> record) {

        log.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        log.info("[WAREHOUSE] Received order at {}", LocalDateTime.now().format(TIME_FMT));
        log.info("  From: topic={}, partition={}, offset={}", record.topic(), partition, offset);
        log.info("  Key (customerId): {}", messageKey);
        log.info("  Order: {} | Customer: {} ({}) | Amount: ${} | Region: {}",
                order.getId(), order.getCustomerName(), order.getCustomerId(),
                order.getTotalAmount(), order.getRegion());

        logHeaders(record);

        try {
            processWarehouseLogic(order);
            // SUCCESS: advance the offset so this message won't be redelivered.
            ack.acknowledge();
            log.info("[WAREHOUSE] Order [{}] processed and acknowledged", order.getId());
        } catch (OrderProcessingException e) {
            // FAILURE: do NOT acknowledge — let the error handler retry then route to DLT.
            log.error("[WAREHOUSE] Failed to process order [{}]: {}", order.getId(), e.getMessage());
            throw e;
        }

        log.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    }

    /**
     * Listens to the Dead Letter Topic for permanently failed messages.
     *
     * DLT messages include special headers added by Spring Kafka:
     *   kafka_dlt-exception-message  → the error that caused the failure
     *   kafka_dlt-original-topic     → where the message came from
     *   kafka_dlt-original-partition → original partition
     *   kafka_dlt-original-offset    → original offset
     *
     * In production this handler would alert the on-call team and store
     * the failed message in a review queue.
     */
    @KafkaListener(
            topics = "${kafka.topics.orders-dlt}",
            groupId = "${kafka.consumer-groups.warehouse}-dlt-handler",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleDeadLetterOrder(
            @Payload Order order,
            ConsumerRecord<String, Order> record,
            Acknowledgment ack) {

        log.warn("[DLT] Dead letter message received — order [{}] for customer [{}]",
                order.getId(), order.getCustomerName());

        record.headers().forEach(header -> {
            if (header.key().startsWith("kafka_dlt")) {
                log.warn("  {}: {}", header.key(), new String(header.value()));
            }
        });

        log.warn("  This order requires manual intervention.");
        // Always acknowledge DLT messages so they do not loop back.
        ack.acknowledge();
    }

    /**
     * Simulates warehouse processing: inventory check, stock reservation, status update.
     *
     * IMPORTANT: In a real system this must be idempotent — Kafka's at-least-once
     * delivery can replay the same message on failure. Check order.getId() against
     * a processed-orders table before doing any side effects.
     */
    private void processWarehouseLogic(Order order) {
        simulateProcessingDelay(100, 300);

        if ("CUST-FAIL".equals(order.getCustomerId())) {
            throw new OrderProcessingException(
                    "Simulated failure: customer [" + order.getCustomerId() + "] flagged for manual review");
        }

        order.setStatus(OrderStatus.PROCESSING);
        log.info("  Items reserved for order [{}]:", order.getId());
        if (order.getItems() != null) {
            order.getItems().forEach(item ->
                    log.info("    {} x{} @ ${}", item.getProductName(), item.getQuantity(), item.getPrice()));
        }
        order.setStatus(OrderStatus.CONFIRMED);
    }

    private void logHeaders(ConsumerRecord<String, Order> record) {
        record.headers().forEach(header -> {
            if (!header.key().startsWith("__")) {
                log.debug("  Header: {} = {}", header.key(), new String(header.value()));
            }
        });
    }

    private void simulateProcessingDelay(int minMs, int maxMs) {
        try {
            Thread.sleep(minMs + (long) (Math.random() * (maxMs - minMs)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
