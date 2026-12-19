package com.example.kafkalab.booking;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

/** PostgreSQL requires the partition key in the primary key. */
public class BookingKey implements Serializable {
    private String bookingId;
    private Instant createdAt;

    public BookingKey() {}
    public BookingKey(String bookingId, Instant createdAt) {
        this.bookingId = bookingId;
        this.createdAt = createdAt;
    }
    @Override public boolean equals(Object other) {
        if (this == other) return true;
        if (!(other instanceof BookingKey key)) return false;
        return Objects.equals(bookingId, key.bookingId) && Objects.equals(createdAt, key.createdAt);
    }
    @Override public int hashCode() { return Objects.hash(bookingId, createdAt); }
}
