package com.kafkalab;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

/**
 * Smoke test: verifies the Spring application context loads successfully
 * against an in-process Kafka broker (no Docker required).
 *
 * @EmbeddedKafka starts an embedded Kafka broker for the duration of the test.
 * @TestPropertySource overrides the bootstrap-servers to point at it.
 */
@SpringBootTest
@DirtiesContext
@EmbeddedKafka(
        partitions = 3,
        topics = {"orders", "order-notifications", "orders.DLT"}
)
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "kafka.topics.orders=orders",
        "kafka.topics.order-notifications=order-notifications",
        "kafka.topics.orders-dlt=orders.DLT",
        "kafka.consumer-groups.warehouse=warehouse-service",
        "kafka.consumer-groups.notification=notification-service"
})
class KafkaLearningLabApplicationTests {

    @Test
    void contextLoads() {
        // Passes when the full application context starts without errors.
    }
}
