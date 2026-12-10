package com.example.kafkalab.booking;

import com.example.kafkalab.messaging.BookingEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface BookingRepository extends JpaRepository<Booking, String> {

    Optional<Booking> findByBookingIdAndGuestId(String bookingId, String guestId);
}
