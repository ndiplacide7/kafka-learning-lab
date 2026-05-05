package com.kafkalab.config;

import com.kafkalab.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Advanced consumer and error-handling configuration.
 *
 * KAFKA CONCEPT — Consumer Groups:
 *
 *   Imagine a call center with 3 phone lines (partitions) and two independent teams:
 *     Team "warehouse-service"    → handles inventory
 *     Team "notification-service" → handles customer emails
 *
 *   Each team gets every call independently (their own offset bookmark).
 *   Within a team, each member handles one phone line at a time.
 *
 *   Partition 0 → warehouse-agent-1  AND  notification-agent-1
 *   Partition 1 → warehouse-agent-2  AND  notification-agent-2
 *   Partition 2 → warehouse-agent-3  AND  notification-agent-3
 *
 * KAFKA CONCEPT — Offset:
 *
 *   Kafka stores ALL messages up to the retention period.
 *   Each consumer group tracks its position (offset) like a bookmark.
 *
 *   Partition 0: [msg0][msg1][msg2][msg3][msg4]
 *                                   ↑
 *                            offset=3 (read up to here)
 *
 *   On restart the consumer resumes from offset 3, not from the beginning.
 *   This gives "at-least-once" delivery — never lost, occasionally duplicated.
 */
@Slf4j
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ConsumerFactory<String, Order> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Process at most 10 records per poll to keep each listener call focused.
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10);

        JsonDeserializer<Order> deserializer = new JsonDeserializer<>(Order.class);
        deserializer.setRemoveTypeHeaders(false);
        deserializer.addTrustedPackages("*");

        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), deserializer);
    }

    /**
     * Listener container factory used by all @KafkaListener methods.
     * Configures manual acknowledgment and wires in the error handler.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Order> kafkaListenerContainerFactory(
            ConsumerFactory<String, Order> consumerFactory,
            KafkaTemplate<String, Order> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, Order> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);
        // MANUAL_IMMEDIATE: the consumer calls ack.acknowledge() explicitly.
        // A message is never marked done until we know processing succeeded.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // 3 threads = 1 per partition for fully parallel processing.
        factory.setConcurrency(3);
        factory.setCommonErrorHandler(errorHandler(kafkaTemplate));

        return factory;
    }

    /**
     * Error handling strategy — retry then route to Dead Letter Topic.
     *
     * Flow when processing fails:
     *   1. Retry up to 3 times with a 2-second pause (handles transient failures)
     *   2. If all retries fail → send to the DLT with failure metadata
     *
     *   Message fails
     *        ↓
     *   Retry 1 (wait 2s) → fails
     *        ↓
     *   Retry 2 (wait 2s) → fails
     *        ↓
     *   Retry 3 (wait 2s) → fails
     *        ↓
     *   → orders.DLT  ← investigate and replay from here
     */
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Order> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> {
                    log.error("Message permanently failed — routing to DLT. " +
                                    "topic={}, partition={}, offset={}, error={}",
                            record.topic(), record.partition(), record.offset(),
                            exception.getMessage());
                    return new org.apache.kafka.common.TopicPartition(
                            record.topic() + ".DLT",
                            record.partition()
                    );
                });

        // FixedBackOff(intervalMs, maxAttempts): 3 attempts with 2 s between each.
        FixedBackOff backOff = new FixedBackOff(2000L, 3L);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        // These are programming bugs, not transient failures — skip retries.
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
        errorHandler.addNotRetryableExceptions(NullPointerException.class);

        return errorHandler;
    }
}
