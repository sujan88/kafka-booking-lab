package com.example.kafkalab.booking;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * A lookup by booking_id alone cannot be pruned: the database probes every month's partition.
 * booking_identity (one small, unpartitioned PK lookup) gives created_at, and the full key
 * (booking_id, created_at) then reads exactly one partition.
 */
@Component
@Profile({"postgres", "mysql"})
public class PartitionedBookingLocator implements BookingLocator {
    private final JdbcTemplate jdbc;
    private final BookingRepository bookings;

    public PartitionedBookingLocator(JdbcTemplate jdbc, BookingRepository bookings) {
        this.jdbc = jdbc;
        this.bookings = bookings;
    }

    @Override
    public Optional<Booking> find(String bookingId) {
        List<Instant> createdAt = jdbc.query(
                "SELECT created_at FROM booking_identity WHERE booking_id = ?",
                (rs, row) -> rs.getTimestamp(1).toInstant(), bookingId);
        if (createdAt.isEmpty()) {
            return Optional.empty();
        }
        return bookings.findById(new BookingKey(bookingId, createdAt.get(0)));
    }
}
