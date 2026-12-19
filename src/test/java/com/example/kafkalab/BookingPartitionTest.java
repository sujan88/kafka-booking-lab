package com.example.kafkalab;

import com.example.kafkalab.booking.BookingRepository;
import com.example.kafkalab.booking.BookingService;
import com.example.kafkalab.outbox.OutboxRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Bean;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.time.YearMonth;

import static org.assertj.core.api.Assertions.*;

@DataJpaTest
@ActiveProfiles("postgres")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({BookingService.class, com.example.kafkalab.booking.PartitionedBookingLocator.class, BookingPartitionTest.JsonConfig.class})
@Testcontainers
class BookingPartitionTest {
    @Container static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");
    @DynamicPropertySource static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
    }
    @TestConfiguration static class JsonConfig {
        @Bean ObjectMapper objectMapper() { return new ObjectMapper().findAndRegisterModules(); }
    }
    @Autowired JdbcTemplate jdbc;
    @Autowired BookingService service;
    @Autowired BookingRepository bookings;
    @Autowired OutboxRepository outbox;

    @BeforeEach void partitions() {
        jdbc.execute("SELECT ensure_booking_month(DATE '2026-01-01')");
        jdbc.execute("SELECT ensure_booking_month(DATE '2026-02-01')");
    }
    void insert(String id, String guest, String timestamp) {
        jdbc.update("INSERT INTO booking VALUES (?, CAST(? AS timestamptz), ?, 'CONFIRMED', 1)",
                id, timestamp, guest);
    }
    String partition(String id) {
        return jdbc.queryForObject("SELECT tableoid::regclass::text FROM booking WHERE booking_id = ?", String.class, id);
    }
    @Test void routesUtcMonthBoundaryAndFiltersGuest() {
        insert("JAN", "G1", "2026-01-31T23:59:59.999999Z");
        insert("FEB", "G1", "2026-02-01T00:00:00Z");
        insert("OTHER", "G2", "2026-01-15T00:00:00Z");
        assertThat(partition("JAN")).isEqualTo("booking_2026_01");
        assertThat(partition("FEB")).isEqualTo("booking_2026_02");
        assertThat(service.bookingsForMonth("G1", YearMonth.of(2026, 1)))
                .extracting(b -> b.bookingId()).containsExactly("JAN");
    }
    @Test void updateKeepsOriginalMonthAndWritesOutbox() {
        insert("OLD", "G1", "2026-01-15T10:00:00Z");
        service.record("OLD", "MODIFIED", "G1");
        bookings.flush();
        assertThat(partition("OLD")).isEqualTo("booking_2026_01");
        var result = service.retriveStatus("OLD", "G1");
        assertThat(result.createdAt()).isEqualTo(Instant.parse("2026-01-15T10:00:00Z"));
        assertThat(result.version()).isEqualTo(2);
        assertThat(outbox.findTopByMessageKeyOrderByIdDesc("OLD")).isPresent();
    }
    @Test void createsCurrentMonthBookingThroughJpa() {
        service.record("NEW", "CONFIRMED", "G1");
        bookings.flush();
        var b = bookings.findByBookingId("NEW").orElseThrow();
        String expected = "booking_" + java.time.format.DateTimeFormatter.ofPattern("yyyy_MM")
                .withZone(java.time.ZoneOffset.UTC).format(b.getCreatedAt());
        assertThat(partition("NEW")).isEqualTo(expected);
    }
    @Test void rejectsDuplicateBookingIdAcrossMonths() {
        insert("DUP", "G1", "2026-01-15T00:00:00Z");
        assertThatThrownBy(() -> insert("DUP", "G1", "2026-02-15T00:00:00Z"))
                .isInstanceOf(org.springframework.dao.DuplicateKeyException.class);
    }
    @Test void prunesFebruaryForJanuaryQuery() {
        String plan = String.join("\n", jdbc.queryForList("""
                EXPLAIN (COSTS OFF) SELECT * FROM booking
                WHERE created_at >= TIMESTAMPTZ '2026-01-01 00:00:00+00'
                  AND created_at < TIMESTAMPTZ '2026-02-01 00:00:00+00'
                """, String.class));
        assertThat(plan).contains("booking_2026_01").doesNotContain("booking_2026_02");
    }
    @Test void maintenanceCreatesUpcomingMonths() {
        Boolean ran = jdbc.queryForObject("SELECT maintain_booking_partitions(3)", Boolean.class);
        assertThat(ran).isTrue();
        String inThreeMonths = "booking_" + YearMonth.now(java.time.ZoneOffset.UTC).plusMonths(3)
                .format(java.time.format.DateTimeFormatter.ofPattern("yyyy_MM"));
        assertThat(jdbc.queryForObject("SELECT to_regclass(?)::text", String.class, inThreeMonths))
                .isEqualTo(inThreeMonths);
    }
    @Test void lookupByIdReadsOnlyItsOwnMonth() {
        insert("ONE", "G1", "2026-01-15T10:00:00Z");
        String plan = String.join("\n", jdbc.queryForList("""
                EXPLAIN (COSTS OFF) SELECT * FROM booking
                WHERE booking_id = 'ONE' AND created_at = TIMESTAMPTZ '2026-01-15 10:00:00+00'
                """, String.class));
        assertThat(plan).contains("booking_2026_01").doesNotContain("booking_2026_02");
        assertThat(service.retriveStatus("ONE", "G1").createdAt()).isEqualTo(Instant.parse("2026-01-15T10:00:00Z"));
    }
    @Test void wrongGuestIsNotFound() {
        insert("MINE", "G1", "2026-01-15T10:00:00Z");
        assertThatThrownBy(() -> service.retriveStatus("MINE", "G2"))
                .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    }
    @Test void missingMonthFailsInsteadOfSilentlyLosingBooking() {
        assertThatThrownBy(() -> insert("FUTURE", "G1", "2099-01-15T00:00:00Z"))
                .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
    }
}
