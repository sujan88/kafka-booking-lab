package com.example.kafkalab.booking;

import java.time.Instant;

public record BookingSummary(String bookingId, String guestId, String status, long version, Instant createdAt) {}
