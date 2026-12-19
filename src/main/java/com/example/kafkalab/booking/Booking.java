package com.example.kafkalab.booking;

import jakarta.persistence.*;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

@Entity
@IdClass(BookingKey.class)
public class Booking {

    @Id
    private String bookingId;
    @Id
    @Column(nullable = false, updatable = false)
    private Instant createdAt;
    private String guestId;
    private String type;
    private long version;

    public Booking(String bookingId, String guestId) {
        this.bookingId = bookingId;
        this.guestId = guestId;
        this.version = 0;
        this.createdAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    public Booking() {

    }

    public Instant getCreatedAt() { return createdAt; }

    public String getBookingId() {
        return bookingId;
    }

    public void setBookingId(String bookingId) {
        this.bookingId = bookingId;
    }

    public String getGuestId() {
        return guestId;
    }

    public void setGuestId(String guestId) {
        this.guestId = guestId;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }


}
