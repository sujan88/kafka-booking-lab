package com.example.kafkalab.booking;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;

import java.sql.SQLException;

import static org.assertj.core.api.Assertions.*;

class BookingConflictHandlerTest {
    private final BookingConflictHandler handler = new BookingConflictHandler();

    @Test void postgresDuplicateKeyIsConflict() {
        var e = new DataIntegrityViolationException("dup", new SQLException("dup", "23505"));
        assertThat(handler.integrity(e).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }
    @Test void mysqlDuplicateKeyIsConflict() {
        var e = new DataIntegrityViolationException("dup", new SQLException("dup", "23000", 1062));
        assertThat(handler.integrity(e).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }
    @Test void missingPartitionStaysAServerError() {
        var e = new DataIntegrityViolationException("no partition", new SQLException("no partition", "23514"));
        assertThatThrownBy(() -> handler.integrity(e)).isSameAs(e);
    }
}
