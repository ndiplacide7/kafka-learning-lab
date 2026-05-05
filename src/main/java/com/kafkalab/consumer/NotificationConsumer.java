package com.kafkalab.consumer;

import com.kafkalab.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

/**
 * Sends customer notifications when orders are placed.
 *
 * KAFKA CONCEPT — Independent Consumer Groups (Fan-Out Pattern):
 *   This consumer listens to the SAME "orders" topic as WarehouseConsumer
 *   but with a DIFFERENT group ID ("notification-service").
 *
 *   Both groups receive ALL messages independently:
 *
 *         orders topic
 *              │ (every message)
 *       ┌──────┴──────┐
 *       ▼             ▼
 *   Warehouse     Notification
 *   Service       Service
 *   (inventory)   (email / SMS)
 *
 *   Each group maintains its own offset. If the notification service
 *   falls behind, it does NOT affect the warehouse service — they are
 *   completely decoupled. This is fundamentally different from a
 *   traditional queue (RabbitMQ / SQS) where each message goes to
 *   exactly ONE consumer.
 *
 * KAFKA CONCEPT — Batch Listening:
 *   To enable batch mode, change the method signature to accept
 *   List<Order> and set batchListener=true on the container factory.
 *   Useful for bulk DB inserts or single bulk API calls (e.g., SendGrid batch).
 *   See the commented-out example at the bottom of this class.
 */
@Slf4j
@Service
public class NotificationConsumer {

    @KafkaListener(
            topics = "${kafka.topics.orders}",
            groupId = "${kafka.consumer-groups.notification}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleOrderNotification(
            @Payload Order order,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment ack) {

        log.info("[NOTIFICATION] Processing order event — partition={}, offset={}", partition, offset);
        log.info("  Order: {} | Customer: {} | Amount: ${}",
                order.getId(), order.getCustomerName(), order.getTotalAmount());

        try {
            sendOrderConfirmationEmail(order);
            sendSmsAlert(order);
            ack.acknowledge();
            log.info("[NOTIFICATION] Notifications sent for order [{}]", order.getId());
        } catch (Exception e) {
            log.error("[NOTIFICATION] Failed to send notification for order [{}]: {}",
                    order.getId(), e.getMessage());
            // Not acknowledging lets the error handler retry and eventually route to DLT.
            throw e;
        }
    }

    // -------------------------------------------------------------------------
    // Batch listener example — uncomment to experiment:
    //
    // To activate:
    //   1. Uncomment the method below.
    //   2. Comment out the single-message listener above.
    //   3. Add factory.setBatchListener(true) in KafkaConsumerConfig.
    //
    // @KafkaListener(
    //     topics = "${kafka.topics.orders}",
    //     groupId = "${kafka.consumer-groups.notification}-batch",
    //     containerFactory = "kafkaListenerContainerFactory"
    // )
    // public void handleOrdersBatch(
    //         List<Order> orders,
    //         @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
    //         @Header(KafkaHeaders.OFFSET) List<Long> offsets,
    //         Acknowledgment ack) {
    //     log.info("[BATCH NOTIFICATION] Received batch of {} orders", orders.size());
    //     orders.forEach(order ->
    //             log.info("  {} for {}", order.getId(), order.getCustomerName()));
    //     ack.acknowledge();
    // }
    // -------------------------------------------------------------------------

    private void sendOrderConfirmationEmail(Order order) {
        simulateDelay(50, 150);
        log.info("  [EMAIL] Confirmation sent to customer [{}] — Order #{} | Total: ${}",
                order.getCustomerId(),
                order.getId().substring(0, 8),
                order.getTotalAmount());
    }

    private void sendSmsAlert(Order order) {
        simulateDelay(30, 100);
        log.info("  [SMS] Alert sent to customer [{}] — Order #{} confirmed!",
                order.getCustomerId(),
                order.getId().substring(0, 8));
    }

    private void simulateDelay(int minMs, int maxMs) {
        try {
            Thread.sleep(minMs + (long) (Math.random() * (maxMs - minMs)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
