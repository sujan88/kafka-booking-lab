package com.example.kafkalab.booking;

import com.example.kafkalab.messaging.BookingEvent;
import com.example.kafkalab.messaging.BookingEventProducer;
import com.example.kafkalab.outbox.OutboxEvent;
import com.example.kafkalab.outbox.OutboxRepository;

import com.example.kafkalab.outbox.OutboxStatus;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class BookingService {

    private final BookingRepository bookings;
    private final OutboxRepository outbox;
    private final ObjectMapper mapper;

    public BookingService(BookingRepository bookings,OutboxRepository outbox,ObjectMapper mapper) {
        this.bookings = bookings;
        this.outbox = outbox;
        this.mapper = mapper;
    }

    @Transactional
    public BookingEvent record(String bookingId, String type, String guestId) {

        String t = type.toUpperCase();
        if (!Set.of("CONFIRMED", "MODIFIED", "CANCELLED", "BOGUS").contains(t)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown type: " + type);
        }


        Booking booking =  bookings.findById(bookingId)
                .orElseGet( () -> new Booking(bookingId, guestId));
        booking.setVersion(booking.getVersion()+1);
        booking.setType(t);
        bookings.save(booking);        // business row

        if (!booking.getGuestId().equals(guestId)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Booking not found");
        }

        BookingEvent event = new BookingEvent(UUID.randomUUID().toString(), bookingId, guestId,
                t, booking.getVersion(), 100, Instant.now());



        outbox.save(new OutboxEvent("booking-events", bookingId, toJson(event)));       // event row, SAME tx
        return event;
    }

    @Transactional(readOnly = true)
    public BookingInfo retriveStatus(String bookingId, String guestId) {
        Booking b = bookings.findByBookingIdAndGuestId(bookingId, guestId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Booking not found"));

        OutboxStatus eventStatus =  outbox.findTopByMessageKeyOrderByIdDesc(bookingId)
                .map(OutboxEvent::getStatus)
                .orElse(null);
        return new BookingInfo(b.getBookingId(),b.getGuestId(),b.getType(),eventStatus,b.getVersion());
    }

    private String toJson(BookingEvent event) {
        try {
           return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

}
