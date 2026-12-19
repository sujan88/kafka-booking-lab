package com.example.kafkalab;

import com.example.kafkalab.booking.BookingRepository;
import com.example.kafkalab.booking.BookingService;
import com.example.kafkalab.outbox.OutboxRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import static org.assertj.core.api.Assertions.*;

@DataJpaTest
@ActiveProfiles("mysql")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({BookingService.class, com.example.kafkalab.booking.PartitionedBookingLocator.class, MySqlBookingPartitionTest.JsonConfig.class})
@Testcontainers
class MySqlBookingPartitionTest {
    @Container static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.4")
            .withCommand("--default-time-zone=+00:00", "--log-bin-trust-function-creators=1")
            .withUrlParam("connectionTimeZone", "UTC")
            .withUrlParam("forceConnectionTimeZoneToSession", "true");
    @DynamicPropertySource static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", mysql::getJdbcUrl);
        r.add("spring.datasource.username", mysql::getUsername);
        r.add("spring.datasource.password", mysql::getPassword);
    }
    @TestConfiguration static class JsonConfig {
        @Bean ObjectMapper objectMapper() { return new ObjectMapper().findAndRegisterModules(); }
    }
    @Autowired JdbcTemplate jdbc;
    @Autowired BookingService service;
    @Autowired BookingRepository bookings;
    @Autowired OutboxRepository outbox;

    YearMonth month() { return YearMonth.now(ZoneOffset.UTC); }
    String partition(YearMonth m) { return "p" + m.format(DateTimeFormatter.ofPattern("yyyyMM")); }
    void insert(String id, String guest, String time) {
        jdbc.update("INSERT INTO booking (booking_id, created_at, guest_id, type, version) VALUES (?, ?, ?, 'CONFIRMED', 1)", id, time, guest);
    }
    int count(String partition, String id) {
        // Partition name comes only from test-generated dates or fixed constants.
        return jdbc.queryForObject("SELECT COUNT(*) FROM booking PARTITION (" + partition + ") WHERE booking_id = ?", Integer.class, id);
    }
    @Test void routesMonthBoundaryAndFiltersGuest() {
        var previous = month().minusMonths(1);
        insert("PREV", "G1", previous.atEndOfMonth() + " 23:59:59.999999");
        insert("CURR", "G1", month().atDay(1) + " 00:00:00");
        insert("OTHER", "G2", month().atDay(1) + " 00:00:00");
        assertThat(count(partition(previous), "PREV")).isEqualTo(1);
        assertThat(count(partition(month()), "CURR")).isEqualTo(1);
        assertThat(service.bookingsForMonth("G1", previous)).extracting(b -> b.bookingId()).containsExactly("PREV");
    }
    @Test void updateRetainsMonthAndOutboxPayload() {
        var previous = month().minusMonths(1);
        insert("OLD", "G1", previous.atDay(15) + " 10:00:00");
        service.record("OLD", "MODIFIED", "G1");
        bookings.flush();
        assertThat(count(partition(previous), "OLD")).isEqualTo(1);
        assertThat(service.retriveStatus("OLD", "G1").createdAt()).isEqualTo(previous.atDay(15).atTime(10, 0).toInstant(ZoneOffset.UTC));
        assertThat(service.retriveStatus("OLD", "G1").version()).isEqualTo(2);
        assertThat(outbox.findTopByMessageKeyOrderByIdDesc("OLD").orElseThrow().getPayload()).contains("MODIFIED");
    }
    @Test void jpaCreatesCurrentMonthBooking() {
        service.record("NEW", "CONFIRMED", "G1");
        bookings.flush();
        var b = bookings.findByBookingId("NEW").orElseThrow();
        var createdMonth = YearMonth.from(b.getCreatedAt().atZone(ZoneOffset.UTC));
        assertThat(count(partition(createdMonth), "NEW")).isEqualTo(1);
    }
    @Test void rejectsDuplicateIdAcrossMonths() {
        insert("DUP", "G1", month().minusMonths(1).atDay(15) + " 00:00:00");
        assertThatThrownBy(() -> insert("DUP", "G1", month().atDay(15) + " 00:00:00"))
                .isInstanceOf(org.springframework.dao.DuplicateKeyException.class);
    }
    @Test void prunesOtherPartitions() {
        var row = jdbc.queryForMap("EXPLAIN SELECT * FROM booking WHERE created_at >= ? AND created_at < ?",
                month().atDay(1).toString(), month().plusMonths(1).atDay(1).toString());
        assertThat(row.get("partitions")).isEqualTo(partition(month()));
    }
    @Test void historicalRowsUseExplicitCatchAll() {
        insert("HISTORY", "G1", "2000-01-01 00:00:00");
        assertThat(count("p_history", "HISTORY")).isEqualTo(1);
    }
    @Test void missingFuturePartitionFails() {
        assertThatThrownBy(() -> insert("FUTURE", "G1", "2099-01-01 00:00:00"))
                .isInstanceOf(org.springframework.dao.DataAccessException.class);
    }
    @Test
    @org.springframework.transaction.annotation.Transactional(propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    void restartAndFutureMaintenancePreserveData() {
        insert("RESTART", "RESTART-GUEST", month().atDay(10) + " 00:00:00");
        var script = new org.springframework.jdbc.datasource.init.ResourceDatabasePopulator(
                new org.springframework.core.io.ClassPathResource("db/partitioned-booking-mysql.sql"));
        script.setSeparator("@@");
        script.execute(jdbc.getDataSource());
        assertThat(count(partition(month()), "RESTART")).isEqualTo(1);
        var future = month().plusMonths(3);
        jdbc.update("CALL ensure_booking_month(?)", future.atDay(1).toString());
        jdbc.update("CALL ensure_booking_month(?)", future.atDay(1).toString());
        insert("MAINTENANCE", "MAINTENANCE-GUEST", future.atDay(10) + " 00:00:00");
        assertThat(count(partition(future), "MAINTENANCE")).isEqualTo(1);
        assertThat(count(partition(month()), "RESTART")).isEqualTo(1);
    }
    @Test void rejectsChangingCreationTime() {
        insert("IMMUTABLE", "G1", month().atDay(10) + " 00:00:00");
        assertThatThrownBy(() -> jdbc.update("UPDATE booking SET created_at = ? WHERE booking_id = ?",
                month().atDay(11) + " 00:00:00", "IMMUTABLE"))
                .isInstanceOf(org.springframework.dao.DataAccessException.class);
    }

    @Test
    @org.springframework.transaction.annotation.Transactional(propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    void scheduledMaintenanceCreatesThreeMonthsAheadAndReleasesLock() throws Exception {
        var maintenance = new com.example.kafkalab.booking.MySqlPartitionMaintenance(jdbc, 3);
        // Simulate the future partition not existing yet. The fixture uses month +3 only.
        var target = month().plusMonths(3);
        jdbc.execute("ALTER TABLE booking DROP PARTITION " + partition(target));
        maintenance.maintain();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'booking' AND PARTITION_NAME = ?",
                Integer.class, partition(target))).isEqualTo(1);
        maintenance.maintain(); // Repeated daily/startup calls are idempotent.
        assertThat(jdbc.queryForObject("SELECT IS_FREE_LOCK(CONCAT('booking-partitions:', LEFT(DATABASE(), 40)))", Integer.class)).isEqualTo(1);
    }
    @Test
    @org.springframework.transaction.annotation.Transactional(propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    void competingSessionCannotRunMaintenance() throws Exception {
        try (var connection = jdbc.getDataSource().getConnection();
             var statement = connection.createStatement()) {
            statement.execute("SELECT GET_LOCK(CONCAT('booking-partitions:', LEFT(DATABASE(), 40)), 0)");
            try {
                assertThatThrownBy(() -> jdbc.update("CALL maintain_booking_partitions(?)", 3))
                        .isInstanceOf(org.springframework.dao.DataAccessException.class)
                        .hasMessageContaining("already running");
            } finally {
                statement.execute("SELECT RELEASE_LOCK(CONCAT('booking-partitions:', LEFT(DATABASE(), 40)))");
            }
        }
        jdbc.update("CALL maintain_booking_partitions(?)", 3);
    }
    @Test
    @org.springframework.transaction.annotation.Transactional(propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    void invalidHorizonDoesNotLeakLock() {
        assertThatThrownBy(() -> jdbc.update("CALL maintain_booking_partitions(?)", 13))
                .isInstanceOf(org.springframework.dao.DataAccessException.class);
        assertThat(jdbc.queryForObject("SELECT IS_FREE_LOCK(CONCAT('booking-partitions:', LEFT(DATABASE(), 40)))", Integer.class)).isEqualTo(1);
    }

}
