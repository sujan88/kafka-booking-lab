package com.example.kafkalab.booking;

import com.example.kafkalab.outbox.OutboxStatus;

public record BookingInfo(String bookingId, String guestId, String status, OutboxStatus pmsStatus, long version, java.time.Instant createdAt) {
}
