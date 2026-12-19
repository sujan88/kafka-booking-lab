package com.example.kafkalab.booking;

import java.util.Optional;

/** Finds one booking by ID. Partitioned databases use the identity registry to hit a single partition. */
public interface BookingLocator {
    Optional<Booking> find(String bookingId);
}
