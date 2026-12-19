package com.example.kafkalab.booking;

import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.sql.SQLException;
import java.util.Map;

/**
 * Two concurrent "first" events for the same booking both build a new Booking with a different
 * createdAt; the identity trigger rejects the second as a duplicate. Report that as 409 so the
 * caller retries (the retry finds the existing row). Other integrity errors, such as a missing
 * month partition, are real faults and stay 500.
 */
@RestControllerAdvice
public class BookingConflictHandler {

    @ExceptionHandler(DataIntegrityViolationException.class)
    public ResponseEntity<Map<String, String>> integrity(DataIntegrityViolationException e) {
        if (isDuplicateKey(e)) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", "Booking was created concurrently; retry the request"));
        }
        throw e;
    }

    static boolean isDuplicateKey(Throwable e) {
        Throwable cause = NestedExceptionUtils.getMostSpecificCause(e);
        return cause instanceof SQLException sql
                && ("23505".equals(sql.getSQLState()) || sql.getErrorCode() == 1062);
    }
}
