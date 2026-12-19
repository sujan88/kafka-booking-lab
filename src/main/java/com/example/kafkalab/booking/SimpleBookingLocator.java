package com.example.kafkalab.booking;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.Optional;

/** Default H2 profile: the booking table is not partitioned, so a plain lookup is fine. */
@Component
@Profile("!postgres & !mysql")
public class SimpleBookingLocator implements BookingLocator {
    private final BookingRepository bookings;

    public SimpleBookingLocator(BookingRepository bookings) {
        this.bookings = bookings;
    }

    @Override
    public Optional<Booking> find(String bookingId) {
        return bookings.findByBookingId(bookingId);
    }
}
