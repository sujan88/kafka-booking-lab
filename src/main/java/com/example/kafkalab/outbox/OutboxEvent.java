package com.example.kafkalab.outbox;

import jakarta.persistence.*;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;

@Entity
public class OutboxEvent {
    @Id
    @GeneratedValue
    private Long id;     // order of creation = order of sending
    private String topic;
    private String messageKey;               // bookingId
    @Lob
    private String payload;             // BookingEvent as JSON
    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 16)
    private OutboxStatus status;                   // PENDING / SENT
    private int attempts;
    private Instant createdAt;


    public OutboxEvent(){}

    public OutboxEvent(String s, String bookingId, String json) {
        this.topic = s;
        this.messageKey = bookingId;
        this.payload = json;
        this.status = OutboxStatus.PENDING;   // every new row starts PENDING; no need to pass it in
        this.attempts = 0;
        this.createdAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getMessageKey() {
        return messageKey;
    }

    public void setMessageKey(String messageKey) {
        this.messageKey = messageKey;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public void setStatus(OutboxStatus status) {
        this.status = status;
    }

    public int getAttempts() {
        return attempts;
    }

    public void setAttempts(int attempts) {
        this.attempts = attempts;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    public void markSent() {
        this.status = OutboxStatus.SENT;
        this.attempts++;
    }

    public void recordFailure() { this.attempts++; }

    public void markFailed()    {
        this.attempts++;
        this.status = OutboxStatus.FAILED; }


}

