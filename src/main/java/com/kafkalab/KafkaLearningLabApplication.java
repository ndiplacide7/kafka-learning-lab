package com.kafkalab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class KafkaLearningLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaLearningLabApplication.class, args);
        System.out.println("""

                ╔══════════════════════════════════════════════════════╗
                ║         Kafka Learning Lab is running!               ║
                ║                                                      ║
                ║   App:      http://localhost:8080                    ║
                ║   Kafka UI: http://localhost:8085                    ║
                ║   Health:   http://localhost:8080/actuator/health    ║
                ╚══════════════════════════════════════════════════════╝
                """);
    }
}
