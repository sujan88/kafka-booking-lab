package com.example.kafkalab.booking;

import com.example.kafkalab.messaging.BookingEvent;
import com.example.kafkalab.messaging.BookingEventProducer;
import com.example.kafkalab.outbox.OutboxEvent;
import com.example.kafkalab.outbox.OutboxRepository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;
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

        Booking booking =  bookings.findById(bookingId)
                .orElseGet( () -> new Booking(bookingId, guestId));
        booking.setVersion(booking.getVersion()+1);
        booking.setType(type);
        bookings.save(booking);        // business row

        BookingEvent event = new BookingEvent(UUID.randomUUID().toString(), bookingId, guestId,
                type, booking.getVersion(), 100, Instant.now());

        outbox.save(new OutboxEvent("booking-events", bookingId, toJson(event)));       // event row, SAME tx
        return event;
    }

    private String toJson(BookingEvent event) {
        try {
           return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

}
