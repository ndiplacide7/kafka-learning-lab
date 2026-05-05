package com.kafkalab.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Defines Kafka topics programmatically via Spring's admin API.
 *
 * KAFKA CONCEPT — Topics, Partitions & Replication:
 *
 *   TOPIC     = a named channel for messages (like a TV channel)
 *   PARTITION = a lane of parallelism inside a topic
 *               → more partitions = more threads can consume simultaneously
 *               → messages within one partition are always in order
 *               → messages across partitions have no ordering guarantee
 *   REPLICATION FACTOR = number of copies for fault tolerance
 *               → 1 is fine for local dev (we only have 1 broker)
 *               → use 3+ in production
 *
 * Visual — orders topic (3 partitions):
 *
 *   Partition 0: [msg1][msg4][msg7]  ← Customer A's orders
 *   Partition 1: [msg2][msg5][msg8]  ← Customer B's orders
 *   Partition 2: [msg3][msg6][msg9]  ← Customer C's orders
 *
 * Partition assignment: hash(key) % numPartitions
 * Same key → always same partition → ordering guaranteed per customer.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    @Value("${kafka.topics.order-notifications}")
    private String notificationsTopic;

    @Value("${kafka.topics.orders-dlt}")
    private String ordersDltTopic;

    /**
     * Main pipeline topic — all new orders land here.
     * 3 partitions → 3 consumer threads can process in parallel.
     * retention.ms = 1 hour (short for dev; extend in production).
     */
    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(ordersTopic)
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "3600000")
                .build();
    }

    /**
     * Downstream notification topic.
     * Demonstrates the fan-out pattern: one input topic feeds many downstream topics.
     */
    @Bean
    public NewTopic notificationsTopic() {
        return TopicBuilder.name(notificationsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    /**
     * Dead Letter Topic — failed messages are parked here after all retries are exhausted.
     *
     * KAFKA CONCEPT — Dead Letter Topic (DLT):
     *   When processing fails permanently, instead of blocking the partition or
     *   silently dropping the message, we route it to the DLT. Messages arrive
     *   with extra headers explaining the failure so the team can investigate
     *   and re-publish once the root cause is fixed.
     *
     * DLT retention is set to 7 days (much longer than the main topic) so
     * there is enough time for manual review.
     */
    @Bean
    public NewTopic ordersDltTopic() {
        return TopicBuilder.name(ordersDltTopic)
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")
                .build();
    }
}
