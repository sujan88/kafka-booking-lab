# kafka-booking-lab

A Spring Boot + Spring Kafka project built to learn Kafka hands-on with a hotel-booking example:
keyed partitions for per-booking ordering, two independent consumer groups, non-blocking retries with a
dead-letter topic (DLT), a version check that restores order after retries, an idempotent consumer,
and a **transactional outbox** so no event is lost when Kafka is down.

## Architecture

```mermaid
flowchart LR
    client(["Client<br/>curl / Postman"])

    subgraph app["Spring Boot app"]
        direction LR
        ctrl["BookingController<br/>POST /bookings/id/type<br/>GET /guests/g/bookings/id"]
        svc["BookingService.record()<br/>@Transactional"]
        relay["OutboxRelay<br/>@Scheduled every 500 ms"]
        prod["BookingEventProducer<br/>acks=all · idempotent"]
        pms["PmsSyncConsumer<br/>@RetryableTopic + applyInOrder"]
        loy["LoyaltyConsumer<br/>dedupe by eventId"]
    end

    subgraph db["H2 database"]
        direction TB
        booking[("BOOKING<br/>one row per booking<br/>status + version")]
        outbox[("OUTBOX_EVENT<br/>one row per event<br/>PENDING / SENT / FAILED")]
        dedupe[("PROCESSED_EVENT<br/>+ POINTS_ENTRY")]
    end

    subgraph kafka["Kafka (Docker)"]
        direction TB
        topic{{"booking-events<br/>3 partitions · key = bookingId"}}
        retry{{"booking-events-retry-0/1/2<br/>2 s · 4 s · 8 s"}}
        dlt{{"booking-events-dlt"}}
    end

    fakepms[["Hotel PMS<br/>FakePmsClient"]]

    client --> ctrl --> svc
    svc -- "ONE transaction" --> booking
    svc -- "ONE transaction" --> outbox
    relay -- "oldest PENDING first" --> outbox
    relay --> prod -- "send + wait for ack → SENT" --> topic
    topic -- "group pms-sync" --> pms
    topic -- "group loyalty" --> loy
    pms -- "next version only<br/>(park gaps, skip stale)" --> fakepms
    pms -- "PMS fails" --> retry -- "still failing / bad data" --> dlt
    retry -. "read again after delay" .-> pms
    loy -- "same tx" --> dedupe
```

### How an event flows

1. **Request:** `POST /bookings/B1/CONFIRMED` → `BookingService.record()` loads the booking, bumps its
   version, and saves the **booking row + an outbox row (PENDING) in one transaction**. It returns at once,
   even if Kafka is down.
2. **Relay:** every 500 ms `OutboxRelay` takes PENDING rows **in id order**, publishes each with
   **key = bookingId**, waits for the ack, and marks it **SENT**. If Kafka is down, the row stays PENDING and
   the relay stops (keeping order) and retries on the next run.
3. **Topic:** the key sends all of a booking's events to **one partition**, so they stay in order.
4. **Two consumer groups each get every event:**
   - **pms-sync** applies events to the hotel PMS. Failures go to **retry topics** (2 s, 4 s, 8 s), then the
     **DLT**; bad data goes straight to the DLT. Because retries can reorder events, `applyInOrder` applies only
     the **next version**, skips stale ones and parks early ones until the gap fills.
   - **loyalty** awards points, recording each **eventId** in the same transaction so duplicates are ignored.

### Code layout

```
com.example.kafkalab
├── config/      KafkaTopicConfig            topic booking-events, 3 partitions
├── messaging/   BookingEvent, BookingEventProducer
├── booking/     Booking, BookingService, BookingController, BookingInfo, BookingRepository
├── outbox/      OutboxEvent, OutboxStatus, OutboxRepository, OutboxRelay
├── pms/         PmsSyncConsumer, FakePmsClient
└── loyalty/     LoyaltyConsumer, ProcessedEvent, PointsEntry (+ repositories)
```

### Endpoints

| Method | Path | What it does |
|---|---|---|
| POST | `/bookings/{bookingId}/{type}?guestId=G1` | Record CONFIRMED / MODIFIED / CANCELLED (or BOGUS to test the DLT) |
| GET | `/guests/{guestId}/bookings/{bookingId}` | Booking status, version and outbox delivery status |
| POST | `/bookings/resend-last` | Re-send the last event with the same eventId (duplicate test) |
| POST | `/admin/pms/down/{true\|false}` | Simulate the hotel PMS being down |
| GET | `/loyalty/{guestId}/points` | Points total (stays correct with duplicates) |

Kafka UI: http://localhost:8085 · H2 console: http://localhost:8080/h2-console (JDBC URL `jdbc:h2:mem:lab`, user `sa`, no password)

## You need

- Java 17 and Maven (`brew install maven`)
- Docker Desktop, running
- IntelliJ (open the folder as a Maven project)

## 1. Start Kafka and Kafka UI

```bash
docker compose up -d
```

Open **http://localhost:8085** (Kafka UI). You'll see the cluster, topics, partitions,
messages with their offsets, and consumer groups with their lag.

## 2. Run the app

```bash
mvn spring-boot:run
```

Watch the console: every line starting `RELAY`, `SENT`, `PMS-SYNC`, `LOYALTY` or `DLT` shows
what Kafka is doing.

## 3. Experiments (do them in order)

**A. Keys keep order.** Send a few events for one booking and a few for others:

```bash
curl -X POST localhost:8080/bookings/B1/CONFIRMED
curl -X POST localhost:8080/bookings/B1/MODIFIED
curl -X POST localhost:8080/bookings/B1/CANCELLED
curl -X POST localhost:8080/bookings/B2/CONFIRMED
curl -X POST localhost:8080/bookings/B3/CONFIRMED
```

Each response shows the version and `PENDING`; a moment later the console shows `RELAY sent outbox #… B1 → p… @…` with the partition and offset. **B1 always gets the same partition**,
with offsets going up. In Kafka UI → Topics → booking-events → Messages, check it.

**B. Two groups each get everything.** In the console, every event is logged by
both `PMS-SYNC` and `LOYALTY`. In Kafka UI → Consumers you'll see both groups and their offsets.

**C. Duplicates are harmless.**

```bash
curl localhost:8080/loyalty/G1/points        # note the number
curl -X POST localhost:8080/bookings/resend-last
curl localhost:8080/loyalty/G1/points        # unchanged; console shows "duplicate ... ignored"
```

**D. Retries don't block.** Take the PMS down, send events, bring it back:

```bash
curl -X POST localhost:8080/admin/pms/down/true
curl -X POST localhost:8080/bookings/B4/CONFIRMED
curl -X POST localhost:8080/bookings/B5/CONFIRMED
# watch: PMS-SYNC retries from booking-events-retry-* topics after 2s, 4s, 8s
curl -X POST localhost:8080/admin/pms/down/false   # bring it back within ~14 s and they succeed
```

Leave it down longer than ~14 seconds and the events land in `booking-events-dlt` (`DLT ... parked`).
Loyalty keeps working the whole time: one failing system doesn't block the others.

**E. Bad data goes straight to the DLT.**

```bash
curl -X POST localhost:8080/bookings/B6/BOGUS     # no retries, straight to DLT
```

**F. Rebalance and lag.** Run a second copy of the app on another port:

```bash
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081
```

In Kafka UI → Consumers, the 3 partitions are now shared between the two instances.
Stop one: its partitions move to the other (a rebalance). Start a third and fourth: with
3 partitions, one instance sits idle.

**G. Replay.** In Kafka UI → Consumers → loyalty, reset offsets to the earliest and restart
the app (H2 is in-memory, so it will re-award points). This shows why Kafka keeps messages and
why consumers need durable dedupe in real systems.

**H. Outbox: Kafka down, nothing lost.**

```bash
docker compose stop kafka
curl -X POST "localhost:8080/bookings/B92/CONFIRMED?guestId=G1"   # returns at once: PENDING
curl localhost:8080/guests/G1/bookings/B92                         # event status PENDING
docker compose start kafka                                          # relay sends it: RELAY sent outbox #…
curl localhost:8080/guests/G1/bookings/B92                         # event status SENT
```

## 4. Tests

```bash
mvn test
```

Testcontainers starts a throwaway Kafka in Docker. The tests prove that a duplicate event
awards points once, and that bad data goes to the DLT.

## 5. Stop

```bash
docker compose down
```

## Optional: AWS MSK (managed Kafka) later

Do this only after the local lab works. Things to know first:

- **It costs money while it exists**, even when idle (brokers or serverless cluster-hours plus storage).
  Check the current MSK pricing page and **delete the cluster when you finish**.
- MSK runs inside a VPC, so your laptop **cannot connect to it directly**. The simple path is a small
  EC2 instance in the same VPC that runs this app (or the Kafka CLI).
- **MSK Serverless** uses IAM authentication: add `software.amazon.msk:aws-msk-iam-auth` and set
  `security.protocol=SASL_SSL`, `sasl.mechanism=AWS_MSK_IAM`, with the matching JAAS config and IAM policy.
- The Spring code doesn't change; only `bootstrap-servers` and the security properties do.

For interviews, the local lab already lets you say truthfully: "I built and tested a booking-events
pipeline with Spring Kafka: keys for ordering, non-blocking retries with a DLT, an idempotent consumer,
and Testcontainers tests."
