package com.kafkalab.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

/**
 * The Kafka message payload sent through the order pipeline.
 *
 * KAFKA CONCEPT — Message anatomy:
 *   KEY   = customerId  → determines the partition (same customer → same partition → ordered)
 *   VALUE = this object → serialized to JSON by JsonSerializer
 *
 * Using the customerId as the key guarantees that all orders from the same customer
 * land in the same partition, so they are processed in the order they were placed.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Order {

    private String id;

    /**
     * Used as the Kafka message KEY — all orders from the same customer
     * route to the same partition, preserving per-customer ordering.
     */
    @NotBlank(message = "customerId is required")
    private String customerId;

    private String customerName;

    @NotNull(message = "items list is required")
    @NotEmpty(message = "Order must contain at least one item")
    @Valid
    private List<OrderItem> items;

    private BigDecimal totalAmount;

    private OrderStatus status;

    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime createdAt;

    private String region;

    /**
     * Factory method — creates a new Order with a generated ID and PLACED status.
     */
    public static Order newOrder(String customerId, String customerName,
                                  List<OrderItem> items, String region) {
        BigDecimal total = items.stream()
                .map(item -> item.getPrice().multiply(BigDecimal.valueOf(item.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        return Order.builder()
                .id(UUID.randomUUID().toString())
                .customerId(customerId)
                .customerName(customerName)
                .items(items)
                .totalAmount(total)
                .status(OrderStatus.PLACED)
                .createdAt(LocalDateTime.now())
                .region(region)
                .build();
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItem {

        @NotBlank(message = "productId is required")
        private String productId;

        @NotBlank(message = "productName is required")
        private String productName;

        private int quantity;

        @NotNull(message = "price is required")
        private BigDecimal price;
    }
}
