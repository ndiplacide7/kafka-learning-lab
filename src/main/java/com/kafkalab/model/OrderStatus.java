package com.kafkalab.model;

/**
 * Represents the lifecycle states of an order.
 *
 * Normal flow:  PLACED → PROCESSING → CONFIRMED → SHIPPED → DELIVERED
 * Failure flow: any state → FAILED → routed to Dead Letter Topic
 */
public enum OrderStatus {

    /** Order placed by the customer and published to Kafka. */
    PLACED,

    /** Warehouse consumer picked it up and is processing it. */
    PROCESSING,

    /** Warehouse confirmed stock is available. */
    CONFIRMED,

    /** Order handed off to the shipping carrier. */
    SHIPPED,

    /** Order successfully delivered to the customer. */
    DELIVERED,

    /** Processing failed — message is routed to the Dead Letter Topic for review. */
    FAILED
}
