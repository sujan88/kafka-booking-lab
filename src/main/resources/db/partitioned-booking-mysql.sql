-- MySQL 8.4. Fresh database only; @@ is Spring's script separator (not mysql CLI syntax).
CREATE TABLE IF NOT EXISTS booking_identity (
    booking_id varchar(255) NOT NULL PRIMARY KEY,
    created_at datetime(6) NOT NULL
) ENGINE=InnoDB COLLATE=utf8mb4_bin@@

-- On first startup, begin monthly partitions at the previous UTC month.
-- Earlier dates belong to the explicitly named p_history catch-all.
CREATE PROCEDURE IF NOT EXISTS initialize_booking_partitions()
BEGIN
    DECLARE first_month DATE;
    SET first_month = DATE_SUB(CAST(DATE_FORMAT(UTC_DATE(), '%Y-%m-01') AS DATE), INTERVAL 1 MONTH);
    SET @booking_ddl = CONCAT(
      'CREATE TABLE IF NOT EXISTS booking (',
      'booking_id varchar(255) NOT NULL, created_at datetime(6) NOT NULL, ',
      'guest_id varchar(255), type varchar(255), version bigint NOT NULL, ',
      'PRIMARY KEY (booking_id, created_at), INDEX booking_guest_created_idx (guest_id, created_at)',
      ') ENGINE=InnoDB COLLATE=utf8mb4_bin PARTITION BY RANGE COLUMNS (created_at) (',
      'PARTITION p_history VALUES LESS THAN (''', first_month, '''), ',
      'PARTITION p', DATE_FORMAT(first_month, '%Y%m'), ' VALUES LESS THAN (''',
      DATE_ADD(first_month, INTERVAL 1 MONTH), '''))');
    PREPARE booking_stmt FROM @booking_ddl;
    EXECUTE booking_stmt;
    DEALLOCATE PREPARE booking_stmt;
END@@
CALL initialize_booking_partitions()@@

-- Extend the upper boundary month by month. No future MAXVALUE partition:
-- missing future months fail visibly instead of silently going into a catch-all.
CREATE PROCEDURE IF NOT EXISTS ensure_booking_month(IN requested_month DATE)
BEGIN
    DECLARE boundary DATE;
    DECLARE target_month DATE;
    IF requested_month IS NULL THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Month is required';
    END IF;
    SET target_month = CAST(DATE_FORMAT(requested_month, '%Y-%m-01') AS DATE);
    SELECT CAST(REPLACE(PARTITION_DESCRIPTION, CHAR(39), '') AS DATE) INTO boundary
      FROM information_schema.PARTITIONS
      WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'booking'
      ORDER BY PARTITION_ORDINAL_POSITION DESC LIMIT 1;
    WHILE boundary <= target_month DO
        SET @booking_ddl = CONCAT('ALTER TABLE booking ADD PARTITION (PARTITION p',
            DATE_FORMAT(boundary, '%Y%m'), ' VALUES LESS THAN (''',
            DATE_ADD(boundary, INTERVAL 1 MONTH), '''))');
        PREPARE booking_stmt FROM @booking_ddl;
        EXECUTE booking_stmt;
        DEALLOCATE PREPARE booking_stmt;
        SET boundary = DATE_ADD(boundary, INTERVAL 1 MONTH);
    END WHILE;
END@@
-- Serialize scheduled maintenance across application instances on this MySQL server.
-- New procedure name installs on existing lab volumes without replacing old routines.
CREATE PROCEDURE IF NOT EXISTS maintain_booking_partitions(IN months_ahead INT)
BEGIN
    DECLARE lock_name VARCHAR(64);
    DECLARE acquired INT DEFAULT 0;
    DECLARE released INT;
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        IF acquired = 1 THEN
            SELECT RELEASE_LOCK(lock_name) INTO released;
        END IF;
        RESIGNAL;
    END;
    IF months_ahead IS NULL OR months_ahead < 0 OR months_ahead > 12 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'months_ahead must be between 0 and 12';
    END IF;
    SET lock_name = CONCAT('booking-partitions:', LEFT(DATABASE(), 40));
    SELECT GET_LOCK(lock_name, 0) INTO acquired;
    IF acquired IS NULL OR acquired <> 1 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Partition maintenance is already running';
    END IF;
    CALL ensure_booking_month(DATE_ADD(UTC_DATE(), INTERVAL months_ahead MONTH));
    SELECT RELEASE_LOCK(lock_name) INTO released;
END@@
CALL maintain_booking_partitions(3)@@

CREATE TRIGGER IF NOT EXISTS booking_identity_insert BEFORE INSERT ON booking
FOR EACH ROW
BEGIN
    DECLARE original_created_at DATETIME(6);
    INSERT INTO booking_identity (booking_id, created_at) VALUES (NEW.booking_id, NEW.created_at)
      ON DUPLICATE KEY UPDATE booking_id = booking_identity.booking_id;
    SELECT created_at INTO original_created_at FROM booking_identity WHERE booking_id = NEW.booking_id FOR UPDATE;
    IF NOT (original_created_at <=> NEW.created_at) THEN
        SIGNAL SQLSTATE '23000' SET MYSQL_ERRNO = 1062,
          MESSAGE_TEXT = 'Booking ID already belongs to another creation time';
    END IF;
END@@
CREATE TRIGGER IF NOT EXISTS booking_identity_update BEFORE UPDATE ON booking
FOR EACH ROW
BEGIN
    IF NOT (OLD.booking_id <=> NEW.booking_id) OR NOT (OLD.created_at <=> NEW.created_at) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Booking identity and creation time are immutable';
    END IF;
END@@
