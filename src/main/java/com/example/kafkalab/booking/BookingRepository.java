package com.example.kafkalab.booking;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.List;
import java.time.Instant;

public interface BookingRepository extends JpaRepository<Booking, BookingKey> {

    Optional<Booking> findByBookingId(String bookingId);

    List<Booking> findByGuestIdAndCreatedAtGreaterThanEqualAndCreatedAtLessThanOrderByCreatedAtAsc(
            String guestId, Instant start, Instant end);

}
