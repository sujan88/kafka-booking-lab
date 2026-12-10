package com.example.kafkalab.messaging;

import java.time.Instant;

/**
 * One event on the booking-events topic.
 *
 * eventId   unique per event: consumers use it to ignore duplicates
 * bookingId used as the Kafka KEY: all events of one booking go to the same partition, in order
 * version   1, 2, 3... per booking: lets a consumer detect events that arrive out of order
 */
public record BookingEvent(
    String eventId,
    String bookingId,
    String guestId,
    String type,       // CONFIRMED, MODIFIED, CANCELLED
    long version,
    int points,
    Instant occurredAt) {
}
