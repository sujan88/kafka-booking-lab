package com.example.kafkalab.outbox;

public enum OutboxStatus {
    PENDING,   // saved, not yet in Kafka
    SENT,      // Kafka acknowledged it
    FAILED     // gave up after max attempts → needs a person (optional)
}