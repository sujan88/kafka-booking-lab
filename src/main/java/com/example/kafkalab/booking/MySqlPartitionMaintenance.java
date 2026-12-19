package com.example.kafkalab.booking;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** DDL runs outside booking transactions; the procedure owns the MySQL session lock. */
@Component
@Profile("mysql")
@ConditionalOnProperty(name = "booking.partitions.enabled", havingValue = "true", matchIfMissing = true)
public class MySqlPartitionMaintenance {
    private static final Logger log = LoggerFactory.getLogger(MySqlPartitionMaintenance.class);
    private final JdbcTemplate jdbc;
    private final int monthsAhead;

    public MySqlPartitionMaintenance(JdbcTemplate jdbc,
            @Value("${booking.partitions.months-ahead:3}") int monthsAhead) {
        if (monthsAhead < 0 || monthsAhead > 12) {
            throw new IllegalArgumentException("booking.partitions.months-ahead must be between 0 and 12");
        }
        this.jdbc = jdbc;
        this.monthsAhead = monthsAhead;
    }

    @EventListener(ApplicationReadyEvent.class)
    @Scheduled(cron = "${booking.partitions.cron:0 0 2 * * *}", zone = "UTC")
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void maintain() {
        try {
            // One CALL uses one connection, including lock acquisition, DDL, and release.
            jdbc.update("CALL maintain_booking_partitions(?)", monthsAhead);
            log.info("MySQL booking partitions ensured through {} months ahead (UTC)", monthsAhead);
        } catch (org.springframework.dao.DataAccessException e) {
            String message = String.valueOf(e.getMostSpecificCause().getMessage());
            if (message.contains("already running")) {
                // Expected with several instances: another one holds the lock.
                log.info("MySQL partition maintenance already running on another instance; skipped");
                return;
            }
            // Preserve application availability; next daily run retries. Operators must monitor this log.
            log.error("MySQL booking partition maintenance failed; next scheduled run will retry", e);
        }
    }
}
