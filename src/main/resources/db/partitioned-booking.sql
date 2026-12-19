-- Fresh PostgreSQL lab database, not an in-place migration of an existing table.
-- @@ separates statements so Spring can execute PostgreSQL dollar-quoted functions.
CREATE TABLE IF NOT EXISTS booking_identity (
    booking_id varchar(255) PRIMARY KEY,
    created_at timestamptz NOT NULL
)@@
CREATE TABLE IF NOT EXISTS booking (
    booking_id varchar(255) NOT NULL,
    created_at timestamptz NOT NULL,
    guest_id varchar(255),
    type varchar(255),
    version bigint NOT NULL,
    PRIMARY KEY (booking_id, created_at)
) PARTITION BY RANGE (created_at)@@
CREATE INDEX IF NOT EXISTS booking_guest_created_idx ON booking (guest_id, created_at)@@

-- A composite primary key alone permits the same booking ID in different months.
-- This small registry preserves the lab's original globally unique booking ID.
CREATE OR REPLACE FUNCTION guard_booking_identity() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE original_created_at timestamptz;
BEGIN
    INSERT INTO booking_identity (booking_id, created_at)
    VALUES (NEW.booking_id, NEW.created_at) ON CONFLICT DO NOTHING;
    SELECT created_at INTO original_created_at FROM booking_identity WHERE booking_id = NEW.booking_id;
    IF original_created_at IS DISTINCT FROM NEW.created_at THEN
        RAISE EXCEPTION 'Booking ID already belongs to another creation time' USING ERRCODE = '23505';
    END IF;
    RETURN NEW;
END;
$$@@
CREATE OR REPLACE TRIGGER booking_identity_guard BEFORE INSERT OR UPDATE ON booking
FOR EACH ROW EXECUTE FUNCTION guard_booking_identity()@@

-- Explicit UTC boundaries, regardless of the PostgreSQL session time zone.
CREATE OR REPLACE FUNCTION ensure_booking_month(month_date date) RETURNS void LANGUAGE plpgsql AS $$
DECLARE start_date date := date_trunc('month', month_date)::date;
DECLARE end_date date := (start_date + interval '1 month')::date;
BEGIN
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I PARTITION OF booking FOR VALUES FROM (%L) TO (%L)',
        'booking_' || to_char(start_date, 'YYYY_MM'),
        start_date::text || ' 00:00:00+00', end_date::text || ' 00:00:00+00');
END;
$$@@
-- Scheduled by PostgresPartitionMaintenance. The transaction-scoped advisory lock lets only one
-- app instance run the DDL; others get false and skip. The lock is released at commit.
CREATE OR REPLACE FUNCTION maintain_booking_partitions(months_ahead int) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    IF months_ahead IS NULL OR months_ahead < 0 OR months_ahead > 12 THEN
        RAISE EXCEPTION 'months_ahead must be between 0 and 12';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtext('booking-partitions')) THEN
        RETURN false;
    END IF;
    PERFORM ensure_booking_month((date_trunc('month', now() AT TIME ZONE 'UTC') + n * interval '1 month')::date)
    FROM generate_series(0, months_ahead) AS n;
    RETURN true;
END;
$$@@
-- Create last month, this month, and next month at application startup.
SELECT ensure_booking_month((date_trunc('month', now() AT TIME ZONE 'UTC') + n * interval '1 month')::date)
FROM generate_series(-1, 1) AS n@@
