package com.kafkalab.producer;

import com.kafkalab.model.Order;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

/**
 * Sends Order messages to Kafka.
 *
 * KAFKA CONCEPT — The Producer:
 *   A producer publishes messages to a topic. It decides:
 *     1. Which topic to publish to
 *     2. The message KEY → determines which partition receives the message
 *     3. Optional HEADERS → metadata that travels with the message
 *
 * KAFKA CONCEPT — Message anatomy:
 *
 *   KEY       → "CUST-001"          (used for partition routing)
 *   VALUE     → { Order JSON }      (the actual payload)
 *   HEADERS   → { source, version } (metadata without polluting the value)
 *   TIMESTAMP → set automatically by Kafka
 *   OFFSET    → assigned by Kafka when the message lands in the partition
 *
 * KafkaTemplate is Spring's abstraction over the raw Kafka producer client.
 * It handles serialization, connection pooling, and async callbacks.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, Order> kafkaTemplate;

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    /**
     * Sends an order asynchronously — returns immediately; the broker confirmation
     * is handled in a callback.
     *
     * WHY customerId as key?
     * Kafka hashes the key to select a partition, so the same customerId always
     * routes to the same partition → FIFO ordering is preserved per customer.
     */
    public void sendOrder(Order order) {
        log.info("Sending order [{}] for customer [{}] to topic [{}]",
                order.getId(), order.getCustomerId(), ordersTopic);

        CompletableFuture<SendResult<String, Order>> future =
                kafkaTemplate.send(buildProducerRecord(order));

        future.whenComplete((result, exception) -> {
            if (exception == null) {
                onSuccess(order, result);
            } else {
                onFailure(order, exception);
            }
        });
    }

    /**
     * Sends an order and BLOCKS until the broker acknowledges receipt.
     *
     * USE CASE: When the HTTP response must only return after Kafka confirms
     *           the message was stored (critical operations, financial events).
     * TRADE-OFF: Adds latency; use async for high-throughput scenarios.
     */
    public SendResult<String, Order> sendOrderSync(Order order) {
        log.info("[SYNC] Sending order [{}] for customer [{}]",
                order.getId(), order.getCustomerId());
        try {
            SendResult<String, Order> result =
                    kafkaTemplate.send(ordersTopic, order.getCustomerId(), order).get();
            onSuccess(order, result);
            return result;
        } catch (Exception e) {
            log.error("Failed to send order [{}] synchronously: {}", order.getId(), e.getMessage());
            throw new RuntimeException("Failed to publish order to Kafka", e);
        }
    }

    /**
     * Sends an order directly to a specific partition, bypassing key-based routing.
     *
     * USE CASE: Routing VIP customers to a dedicated "fast lane" partition
     *           that a higher-priority consumer handles.
     * NOTE: In most cases, let Kafka's partitioner decide — only use this
     *       when you have a deliberate routing requirement.
     */
    public void sendOrderToPartition(Order order, int partition) {
        log.info("[EXPLICIT PARTITION] Sending order [{}] to partition [{}]",
                order.getId(), partition);

        ProducerRecord<String, Order> record = new ProducerRecord<>(
                ordersTopic, partition, order.getCustomerId(), order);

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex == null) onSuccess(order, result);
            else onFailure(order, ex);
        });
    }

    /**
     * Builds a ProducerRecord with custom headers.
     *
     * KAFKA CONCEPT — Headers:
     *   Headers are key-value metadata attached to a message, similar to HTTP headers.
     *   Consumers can inspect headers to make routing decisions without deserializing
     *   the full message body — useful for filtering, tracing, and versioning.
     */
    private ProducerRecord<String, Order> buildProducerRecord(Order order) {
        ProducerRecord<String, Order> record = new ProducerRecord<>(
                ordersTopic, order.getCustomerId(), order);

        record.headers()
                .add(new RecordHeader("source", "order-api".getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader("version", "1.0".getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader("region", order.getRegion().getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader("event-type", "ORDER_PLACED".getBytes(StandardCharsets.UTF_8)));

        return record;
    }

    /**
     * Called on successful broker acknowledgment.
     * RecordMetadata tells us the exact topic, partition, and offset where
     * the message was stored — helpful for debugging and tracing.
     */
    private void onSuccess(Order order, SendResult<String, Order> result) {
        log.info("Order [{}] delivered — topic=[{}] partition=[{}] offset=[{}]",
                order.getId(),
                result.getRecordMetadata().topic(),
                result.getRecordMetadata().partition(),
                result.getRecordMetadata().offset());
    }

    private void onFailure(Order order, Throwable ex) {
        log.error("Failed to deliver order [{}] to Kafka: {}", order.getId(), ex.getMessage(), ex);
    }
}
