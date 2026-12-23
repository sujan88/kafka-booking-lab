# kafka-booking-lab

A Spring Boot + Spring Kafka project built to learn Kafka hands-on with a hotel-booking example:
keyed partitions for per-booking ordering, two independent consumer groups, non-blocking retries with a
dead-letter topic (DLT), a version check that restores order after retries, an idempotent consumer,
and a **transactional outbox** so no event is lost when Kafka is down.

## Complete system architecture

The diagram shows the implemented local system. The Docker application is the default Compose setup; IntelliJ is an optional second instance. Database profiles are alternatives, and the Docker app currently uses H2 in memory.

```mermaid
flowchart TB
    User["User / curl / Postman"]
    Browser["Browser: localhost:8085"]
    IDE["Optional IntelliJ instance<br/>HTTP localhost:8080<br/>Kafka localhost:9092<br/>Separate default H2 database"]

    subgraph Desktop["Docker Desktop: Compose project kafka-booking-lab"]
        subgraph App["booking-app container:8080 - Mac localhost:8081"]
            API["BookingController<br/>POST booking / GET status"]
            Service["BookingService.record<br/>One database transaction"]
            Relay["OutboxRelay<br/>Poll every 500 ms"]
            Producer["BookingEventProducer<br/>Key = bookingId; wait for Kafka ack"]
            PMS["PmsSyncConsumer<br/>Group: pms-sync<br/>Version ordering state in memory"]
            Loyalty["LoyaltyConsumer<br/>Group: loyalty<br/>Deduplicate by eventId"]
            Fake["FakePmsClient<br/>Simulated hotel system"]
            Replay["DltReplayer<br/>Manual replay of transient failures"]
            Health["Actuator health / metrics<br/>Non-root booking-user<br/>1 CPU / 1 GiB container / 512 MiB max heap"]
        end

        DB[("Default database: H2 in app memory<br/>BOOKING + OUTBOX_EVENT<br/>PROCESSED_EVENT + POINTS_ENTRY")]

        subgraph Broker["Kafka container:9092 host / :29092 internal"]
            Topic["booking-events<br/>3 partitions; key = bookingId"]
            Retry["Retry topics<br/>2 s, 4 s, 8 s delays"]
            DLT["booking-events-dlt"]
        end

        UI["Kafka UI container:8080<br/>Published on Mac:8085"]
        MySQL[("Optional MySQL container:3306<br/>Mac:3307")]
        PG[("Optional PostgreSQL container:5432<br/>Mac:5433")]
        MV[("Named volume<br/>booking-mysql")]
        PV[("Named volume<br/>booking-postgres")]
    end

    User -->|"localhost:8081"| API
    User -. "localhost:8080 if running" .-> IDE
    API --> Service
    Service -->|"Booking + PENDING outbox together"| DB
    DB -->|"Oldest pending rows"| Relay
    Relay --> Producer
    Producer -->|"kafka:29092"| Topic
    Relay -->|"Mark SENT after broker ack"| DB
    Topic -->|"Independent consumer group"| PMS
    Topic -->|"Independent consumer group"| Loyalty
    PMS -->|"Next version only"| Fake
    PMS -->|"Transient failure"| Retry
    Retry -->|"Retry later"| PMS
    PMS -->|"Invalid data / exhausted retries"| DLT
    DLT --> Replay
    API -. "Admin replay endpoint" .-> Replay
    Replay -->|"Same eventId; transient failures only"| Topic
    Loyalty -->|"Dedupe + points in one transaction"| DB
    Browser --> UI
    UI -->|"kafka:29092"| Topic
    IDE -. "Same groups share partitions" .-> Topic
    Service -. "Alternative profile, not default" .-> MySQL
    Service -. "Alternative profile, not default" .-> PG
    MySQL --- MV
    PG --- PV
```

**Read the arrows:** HTTP request → booking/outbox transaction → relay → Kafka → two independent consumer groups. A Kafka acknowledgement marks the outbox SENT; it does not confirm that the PMS has applied the event. Selecting MySQL/PostgreSQL replaces the app's data source for all JPA entities, not just the booking service. Container JDBC addresses and Spring profiles must be configured explicitly.

**Two running app instances:** IntelliJ and Docker share partition ownership within each group, not their default H2 data or process-local PMS ordering state. The diagrams describe a learning setup, not a production-safe multi-replica system.

## Docker: from source to running services

```mermaid
flowchart TB
    subgraph Mac["Project files on your Mac"]
        Source["pom.xml + src/<br/>Application source"]
        DF["Dockerfile<br/>Defines two build stages"]
        Ignore[".dockerignore<br/>Exclude local target/, Git/IDE metadata, .env"]
        Compose["docker-compose.yml<br/>Runtime configuration and dependencies"]
        Tests["mvn test with Java 17<br/>Testcontainers uses Docker"]
    end

    subgraph Build["Stage 1: build - Maven + JDK 17"]
        Inputs["COPY pom.xml + src/ to /build"]
        Maven["RUN mvn -B -DskipTests package<br/>Tests already ran separately"]
        Jar["/build/target/kafka-booking-lab-0.0.1-SNAPSHOT.jar"]
    end

    subgraph Runtime["Stage 2: runtime - JRE 17"]
        User["Create booking-user<br/>USER booking-user"]
        AppJar["/app/app.jar<br/>Only JAR copied from build stage"]
        Entry["ENTRYPOINT java -jar app.jar"]
    end

    Image["Final image: kafka-booking-lab:compose<br/>No Maven/source/build directory copied"]

    subgraph Run["Compose runtime: kafka-booking-lab_default network"]
        Kafka["Kafka starts<br/>Health probe must pass"]
        Container["booking-app<br/>Mac 8081 → container 8080<br/>Kafka address: kafka:29092"]
        Limits["Runtime settings<br/>1 GiB memory; 1 CPU<br/>JAVA_TOOL_OPTIONS: -Xms256m -Xmx512m"]
        Memory["H2 in JVM memory<br/>Lost when app process stops"]
        Persistent["Optional DB containers<br/>Named volumes outlive containers"]
    end

    Source --> Tests
    Tests -->|"Proceed after success"| Inputs
    Source --> Inputs
    Ignore -. "Filters build context" .-> Inputs
    DF -. "Build instructions" .-> Build
    Inputs --> Maven --> Jar
    Jar -->|"COPY --from=build"| AppJar
    User --> Entry
    AppJar --> Entry
    Entry --> Image
    Image --> Container
    Compose -->|"Configure services"| Run
    Kafka -->|"depends_on: service_healthy"| Container
    Limits --> Container
    Container --> Memory
    Container -. "Requires explicit DB profile and JDBC config" .-> Persistent
```

**Update loop:** save → test → `docker compose up -d --build --no-deps booking-app` → verify health and changed HTTP behavior. Dockerfile/source changes need an image rebuild; Compose-only runtime changes normally need container recreation without rebuilding. The application image and container are separate objects.


## Docker interview lab: build, run, update

This project now runs as a Java 17 application container alongside Kafka using the existing Compose file. Completed work: multi-stage image builds, non-root execution, `.dockerignore`, service networking, dependency readiness, CPU/memory limits, and persistent-volume exercises. Jenkins, ECR, ECS/Fargate, ALB and automated rollback are future lessons; they are not implemented yet.

### Quick start: Docker application

Run from the project directory with Docker Desktop running:

```bash
# Verify the local test runtime (exports apply to this terminal session).
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
mvn -version
mvn test
```

Confirm Maven reports Java 17 and tests pass. The tests use Testcontainers and require Docker. Then:

```bash
docker compose config --quiet
docker compose up -d --build booking-app kafka-ui
docker compose logs --tail=100 -f booking-app
```

`config --quiet` validates the saved YAML. `up -d --build` builds the image and starts the selected services plus dependencies. The app waits for Kafka's readiness probe; Kafka UI has only a start-order dependency. Press Ctrl+C to leave log following without stopping the app.

```bash
curl http://localhost:8081/actuator/health
curl -X POST 'http://localhost:8081/bookings/DOCKER-README-1/CONFIRMED?guestId=G-docker'
docker compose logs --tail=100 booking-app
```

Expect health `UP`, a booking response, then relay, PMS and loyalty consumer logs. Use a new booking ID for repeat exercises. Stop IntelliJ's app if you want only Docker's instance to consume events. By default this app uses **in-memory H2**, even if the optional database containers are running.

### Build and deployment flow

```mermaid
flowchart LR
    Source["Save pom.xml and Java source"] --> Tests["Mac: Maven tests with Java 17"]
    Tests --> Build["Docker build stage: Maven + JDK 17"]
    Build --> Jar["/build/target/application.jar"]
    Jar --> Runtime["Runtime stage: JRE 17 + /app/app.jar"]
    Runtime --> Image["Image: kafka-booking-lab:compose"]
    Image --> Replace["Compose creates or replaces booking-app"]
    Replace --> Check["Verify HTTP behavior, health and Kafka consumers"]
```

| File | Responsibility |
|---|---|
| [Dockerfile](Dockerfile) | Build the JAR and package the runtime image |
| [.dockerignore](.dockerignore) | Filter files sent as build context; exclude local `target/`, Git/IDE metadata and `.env` files |
| [docker-compose.yml](docker-compose.yml) | Configure services, networking, ports, environment, readiness and resource limits |
| [application.yml](src/main/resources/application.yml) | Default Spring settings; overridden by runtime environment variables |

There are **two stages because there are two `FROM` instructions**. The first uses `maven:3.9.12-eclipse-temurin-17 AS build`, copies `pom.xml` and `src/`, and runs `mvn -B -DskipTests package`. `-B` means batch mode; test execution is skipped here because tests run separately before image building.

The second stage uses `eclipse-temurin:17-jre`, creates `booking-user`, copies only the JAR with `COPY --from=build`, selects `USER booking-user`, and starts Java with `ENTRYPOINT ["java", "-jar", "app.jar"]`. Maven and source are not copied into the final image. Runtime base-image system files remain. Base-image tags can receive patch updates; release pipelines should record/pin the image digest and architecture as appropriate.

`WORKDIR /build` is inside the build stage's filesystem, not a folder on your Mac. The runtime stage has its own `/app`. `.dockerignore` excludes your Mac's `target/`, while Maven still creates `/build/target/` inside the build stage. **Build in the workshop; ship only the product.**

To inspect the build stage without changing the running app:

```bash
docker build --target build -t kafka-booking-lab:build-inspect .
docker run --rm -it --entrypoint sh kafka-booking-lab:build-inspect
# Inside: pwd; ls -la /build; ls -lh /build/target
# Leave with: exit
```

### Networking: which address belongs where?

| Who is connecting? | Address | Purpose |
|---|---|---|
| Browser on your Mac | `http://localhost:8085` | Kafka UI website |
| Browser/curl on your Mac | `http://localhost:8081` | Docker booking app HTTP API |
| Browser/curl on your Mac | `http://localhost:8080` | IntelliJ/Maven app HTTP API, when running |
| Java app running in IntelliJ | `localhost:9092` | Kafka protocol: publish and consume |
| Java app inside Docker | `kafka:29092` | Kafka over the Compose network |
| Kafka UI container | `kafka:29092` | Kafka over the Compose network |
| MySQL client on your Mac | `localhost:3307` | Optional MySQL; containers use `mysql:3306` |
| PostgreSQL client on your Mac | `localhost:5433` | Optional PostgreSQL; containers use `postgres:5432` |

```mermaid
flowchart LR
    Curl["Mac curl: localhost:8081"] -->|"port mapping 8081:8080"| App
    IDE["IntelliJ app: localhost:8080"] -->|"localhost:9092"| Broker
    Browser["Mac browser: localhost:8085"] -->|"port mapping 8085:8080"| UI
    subgraph Network["Compose project network: kafka-booking-lab_default"]
        App["booking-app:8080"] -->|"kafka:29092"| Broker["Kafka broker"]
        UI["kafka-ui:8080"] -->|"kafka:29092"| Broker
    end
```

`localhost` means the caller's own environment. Inside booking-app it refers to that container, not Kafka or your Mac. Port 9092 speaks Kafka protocol, not HTTP, so it is not a browser page. Compose supplies service-name DNS on the project network. Kafka's advertised listeners return the appropriate reachable addresses: host `localhost:9092`, container `kafka:29092`.

### Multiple app instances and Kafka partitions

```mermaid
flowchart TD
    Events["booking-events: key = bookingId"] --> P0["Partition 0"]
    Events --> P1["Partition 1"]
    Events --> P2["Partition 2"]
    subgraph Group["Consumer group: pms-sync - example assignment"]
        I["IntelliJ instance: HTTP 8080"]
        D["Docker instance: HTTP 8081"]
    end
    P0 --> I
    P1 --> I
    P2 --> D
```

**Key chooses partition; group assignment chooses consumer.** HTTP ports do not determine partition ownership. The producer uses bookingId as the key; with unchanged partition count/partitioning, events for that key map to the same partition. Within each consumer group, each partition has one owner at a time. Assignments above are examples and can change after rebalance.

`loyalty` is a separate group: it receives the topic independently and has its own assignments. With three main-topic partitions, at most three consumers in one group can actively consume that topic; a fourth is idle. A departing consumer's partitions move to surviving members. New owners resume from committed offsets, and messages can be redelivered.

A request accepted on IntelliJ can therefore be consumed in Docker. **Each instance defaults to a separate H2 database**, so loyalty totals and booking state are not shared across instances. PMS ordering/parking state is also process-local and resets on restart or moves inadequately across rebalance. Do not describe this lab as a production-safe multi-replica deployment.

### Resource limits and readiness

The current booking-app service uses:

```yaml
mem_limit: 1g
cpus: 1.0
environment:
  SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:29092
  JAVA_TOOL_OPTIONS: "-Xms256m -Xmx512m"
depends_on:
  kafka:
    condition: service_healthy
```

- `1g` limits container memory to 1 GiB; `cpus: 1.0` limits CPU bandwidth to one CPU equivalent, not a dedicated physical core.
- `-Xms256m` sets initial heap; `-Xmx512m` limits maximum heap. Total container memory also includes metaspace, stacks, direct buffers and native JVM memory. A container can be OOM-killed even below Xmx. **Heap is one room; container memory is the whole house.**
- The observed ~442 MiB usage with health UP was a snapshot, not a production capacity test.
- Kafka's health check lists topics every 10 seconds, has a 10-second timeout, a 30-second startup grace period and six counted consecutive failures before unhealthy. Exit code 0 means success. Output is intentionally redirected to `/dev/null`.
- `service_healthy` gates app startup; it does not automatically restart the app if Kafka becomes unhealthy later.

```bash
docker compose stats --no-stream booking-app
docker inspect kafka --format '{{json .State.Health}}'
docker compose exec booking-app java -XshowSettings:vm -version
```

The last command starts a **separate short-lived JVM** with the container environment. It does not measure the running Spring Boot JVM's heap usage.

### Apply a new code change

```bash
# Save source, confirm Java 17, and proceed only after tests pass.
mvn -version
mvn test

# Rebuild image and update only the app; existing Kafka must be ready.
docker compose up -d --build --no-deps booking-app

# Verify startup and the endpoint affected by your change.
docker compose logs --tail=100 -f booking-app
# Ctrl+C, then:
curl http://localhost:8081/actuator/health
```

**Save → test → build image → replace container → verify behavior.** Local `mvn package`/IntelliJ Build is not needed: Docker packages the JAR. For changes only to Compose environment, ports or resource limits, use `docker compose up -d --no-deps booking-app` without `--build`. A configuration change recreates the app; in-memory H2 data resets. `docker compose config` confirms what is saved, not what is already applied to a running container.

The controller currently includes a learning marker, `"buildLabel": "lab3-v4"`, in the **booking POST HTTP response only**. Change/save that marker and use a fresh booking ID to prove a new image contains your source change. It is not part of the Kafka event or booking GET response. Build cache reuses unchanged steps; changing copied source invalidates dependent compilation steps.

### Tags, container lifecycle and troubleshooting

| Command/concept | Meaning |
|---|---|
| `docker run` | Creates a new container; a name must be unique even among stopped containers |
| `docker start` / `docker restart` | Uses the same container and original image/configuration |
| `docker stop` | Stops the process; retains the container and writable layer |
| `docker rm` | Removes a stopped container and its writable layer |
| `docker compose up -d --build booking-app` | Builds and reconciles the service with the image/configuration |
| `docker compose exec booking-app id` | Runs a command in an existing running app container |
| Image tag vs image ID | A tag is a movable label; the ID identifies the image content |

A rebuild does not modify existing containers. In the buildLabel exercise, the tag and running app still referenced the original image. Rebuilding produced a new ID; replacing the app exposed the new response. This was not proof of faulty cache behavior.

```bash
# Compare running and tagged image IDs without assuming a container name.
docker inspect "$(docker compose ps -q booking-app)" --format '{{.Image}}'
docker image inspect kafka-booking-lab:compose --format '{{.Id}}'
```

| Symptom | First checks |
|---|---|
| New response field missing | Save file; correct project; call POST on 8081; compare image IDs |
| Mockito errors mention Java 25 | Select Java 17 in the same shell; verify `mvn -version` |
| App missing in Docker Desktop | Expand kafka-booking-lab; disable running-only filter; `docker compose ps -a` |
| App exited / health unavailable | `docker compose logs --tail=100 booking-app` |
| Resource limit still 7.75 GiB | Check saved `docker compose config`, then apply with `up -d` |
| Kafka unavailable | Broker health, service network and internal address `kafka:29092` |
| Permission denied under `/app` | Expected for root-owned directory; use `/tmp` or an explicitly owned subdirectory |

### Non-root execution: verify permissions

`booking-user` is a readable account name; UID/GID and filesystem permissions enforce access. A non-zero UID is non-root. Renaming `app` to `booking-user` does not itself add security. Password login is unnecessary for the application process; do not bake passwords into images. Docker access can override the container user, so protect Docker access separately.

```bash
docker compose exec booking-app id
# Expected denial with the current root-owned /app:
docker compose exec booking-app sh -c 'touch /app/permission-test'
# Expected success and cleanup:
docker compose exec booking-app sh -c \
  'touch /tmp/permission-test && ls -l /tmp/permission-test && rm /tmp/permission-test'
```

For an optional writable `/app/tmp`, add `RUN mkdir -p /app/tmp && chown booking-user:booking-user /app/tmp` before `USER booking-user`, then rebuild. Keep `/app/app.jar` root-owned. `&&` executes the next command only on success; shell `\` continues a command onto the next line.

### Storage survival: restart is not removal

| Data location | Restart same container | Remove and replace container |
|---|---|---|
| JVM memory / H2 `jdbc:h2:mem:lab` | **Lost** | **Lost** |
| Container writable filesystem | **Kept** | **Lost** |
| Named volume | **Kept** | **Kept when the same volume is mounted again** |

**Restart clears process memory. Removal deletes the container writable layer. Named volumes outlive containers.** A mounted volume alone does not preserve H2 `mem`; the application must write its data to persistent storage. A volume is not a backup.

```mermaid
flowchart LR
    A["Container A writes /data/message.txt"] --> V[("Named volume: booking-lab-data")]
    A --> Removed["Container A removed"]
    V --> B["New container B mounts same volume and reads file"]
```

MySQL mounts `booking-mysql:/var/lib/mysql`; PostgreSQL mounts `booking-postgres:/var/lib/postgresql/data`. Compose normally names them `kafka-booking-lab_booking-mysql` and `kafka-booking-lab_booking-postgres`: project prefix + volume key. `local` is the driver, not part of the name. `docker volume inspect` shows metadata; its Mountpoint is inside Docker Desktop's managed Linux environment, not directly in Finder. Docker Desktop's Volumes view can browse the data.

```bash
docker volume ls
docker volume inspect kafka-booking-lab_booking-mysql
# Practice volume: first container writes, is removed; second reads.
docker volume create booking-lab-data
docker run --rm --mount type=volume,source=booking-lab-data,target=/data \
  alpine:latest sh -c 'echo "booking data survives" > /data/message.txt'
docker run --rm --mount type=volume,source=booking-lab-data,target=/data \
  alpine:latest cat /data/message.txt
```

Kafka currently has no explicitly configured persistent data volume. Treat broker recreation as a potential loss of lab messages/offsets. Do not run `docker compose down -v` casually: it deletes declared named volumes and their data. Normal `docker compose down` removes service containers/networks while retaining named volumes.

### Current production boundaries and next pipeline

This is a local learning setup: H2/process-local state, single Kafka broker with replication factor 1, plaintext Kafka, caller-supplied guest IDs/admin controls without authentication, and schema initialization/Hibernate updates are not a complete production design. Multiple app replicas need durable shared state, outbox row claiming, concurrency control and robust idempotency. Production also needs access controls, secret management, migrations, monitoring, graceful shutdown, backups and tested recovery.

The intended next pipeline is **not implemented yet**:

```mermaid
flowchart LR
    GitHub --> Jenkins --> Tests["Maven tests"] --> Build["Docker build"]
    Build --> ECR["ECR image tagged with Git SHA"]
    ECR --> Revision["ECS task definition revision"] --> Service["ECS service on Fargate"]
    Users --> ALB --> Service
```

ECR stores images; ECS service maintains tasks; ALB routes user traffic. No paid AWS resources are created by these local labs. The current Git SHA tag / ECS flow remains future work.


## Event flow and source reference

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

## 1. Start Kafka and Kafka UI for a host-run app

The commands in this original lesson run the Java app on your Mac at port 8080. To run the Docker app instead, use the Docker quick start above and port 8081. Stop a running Compose app with `docker compose stop booking-app` when you want only the host instance consuming.

```bash
docker compose up -d kafka kafka-ui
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

## Next lesson: monthly booking table partitions

Use the optional PostgreSQL profile to store bookings by their UTC creation month, while keeping the existing Kafka flow. See [the hands-on partitioning lesson](docs/monthly-booking-partitions.md) for startup commands, a diagram, two-month fixtures, `tableoid`, pruning with `EXPLAIN`, maintenance, and tests. Sharding is not part of this lesson.

### MySQL alternative: run in IntelliJ IDEA

The `mysql` profile uses MySQL 8.4 and stores bookings in monthly partitions based on their immutable UTC `createdAt`. MySQL, PostgreSQL and H2 have separate data. Select one database profile at a time; switching profiles does not migrate bookings.

#### 1. Start the services

Start Docker Desktop, then run from the project directory in IntelliJ's Terminal:

```bash
docker compose --profile mysql up -d mysql kafka kafka-ui
```

This starts MySQL on `localhost:3307`, Kafka on `localhost:9092`, and Kafka UI on `http://localhost:8085`. MySQL data persists in its own `booking-mysql` volume.

#### 2. Configure IntelliJ

Reload the Maven project to download the MySQL JDBC driver. Open **Run → Edit Configurations** and select `KafkaBookingLabApplication`:

| Setting | Value |
|---|---|
| Main class | `com.example.kafkalab.KafkaBookingLabApplication` |
| JRE | Java 17 |
| Program arguments | `--spring.profiles.active=mysql` |

If Program arguments is hidden, enable it under **Modify options**. Replace any existing `postgres` profile argument. Stop the previously running application to free port 8080, then click **Run**. Confirm that the startup log shows the `mysql` profile.

Alternatively, run from the terminal:

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=mysql
```

#### 3. Connect a database client

The MySQL profile disables H2 Console. Use IntelliJ's Database tool or a MySQL client: host `localhost`, port `3307`, database `booking_lab`, user `lab`, password `lab`. These are local learning credentials. The app uses UTC JDBC settings in `application-mysql.yml`; its TLS-disabled/public-key-retrieval defaults are for the local lab only.

Alternatively, open the MySQL CLI in its container:

```bash
docker compose --profile mysql exec mysql mysql -u lab -p booking_lab
```

Enter `lab` when prompted. This client runs inside MySQL's container; it does not require a MySQL CLI installed on your Mac.

#### 4. Create and query bookings

```bash
curl -X POST 'http://localhost:8080/bookings/MYSQL-1/CONFIRMED?guestId=G1'
curl 'http://localhost:8080/guests/G1/bookings/MYSQL-1'
```

Use the UTC creation month returned by the API, for example:

```bash
curl 'http://localhost:8080/guests/G1/bookings?month=2026-12'
```

In your MySQL client, run:

```sql
-- All bookings across partitions
SELECT * FROM booking;

-- List available partitions and their exclusive upper boundaries
SELECT PARTITION_NAME, PARTITION_DESCRIPTION
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = DATABASE()
  AND TABLE_NAME = 'booking'
ORDER BY PARTITION_ORDINAL_POSITION;

-- Only December 2026 bookings, if p202612 exists in the list above
SELECT * FROM booking PARTITION (p202612);

-- Normal date-filtered query: inspect the partitions column in EXPLAIN
EXPLAIN SELECT * FROM booking
WHERE created_at >= '2026-12-01 00:00:00'
  AND created_at <  '2027-01-01 00:00:00';
```

MySQL partitions are named `pYYYYMM` inside `booking`; they are not standalone tables. Each row is stored once. The application inserts into `booking`, and MySQL selects the partition from `created_at`. Modifying a booking preserves its creation month.

#### 5. Automatic partition maintenance (Spring + stored procedure)

With the `mysql` profile, `MySqlPartitionMaintenance` runs after application startup and **daily at 02:00 UTC**. It calls:

```sql
CALL maintain_booking_partitions(3);
```

This ensures the current month **and the next three calendar months** exist. For example, in December 2026, monthly coverage extends through March 2027 (upper boundary April 1). SQL initialization also ensures this default horizon before the application starts serving requests.

```mermaid
flowchart TD
  S[Application ready or daily 02:00 UTC] --> J[MySqlPartitionMaintenance]
  J --> P[CALL maintain_booking_partitions 3]
  P --> L[Acquire MySQL named lock for this database]
  L --> E[ensure_booking_month adds missing months]
  E --> R[Release lock and log success]
```

The wrapper procedure coordinates application instances connected to the same MySQL server using `GET_LOCK`. It releases its session lock on success or SQL errors. If another instance holds the lock, that call fails immediately and is logged; the scheduled job retries the next day. Calls are idempotent: existing partitions and rows are retained. MySQL DDL implicitly commits, so the job runs outside booking transactions.

Configuration in `application-mysql.yml`:

```yaml
booking:
  partitions:
    enabled: true
    months-ahead: 3
    cron: "0 0 2 * * *"
```

`months-ahead` accepts 0–12. The cron uses Spring's six fields (seconds first), always in UTC. To observe frequent runs locally, set `cron: "0 * * * * *"` (every minute), then restart. Look for `MySQL booking partitions ensured` or a maintenance failure in the application log. Disabling `enabled` stops the Spring job; schema initialization still creates the default three-month horizon.

Manual maintenance uses the same coordinated procedure:

```sql
CALL maintain_booking_partitions(3);
```

`ensure_booking_month('2027-06-01')` remains the lower-level procedure for an explicit target month. It is not independently locked: use it only when other maintenance is stopped. Existing historical rows remain in `p_history`; maintenance does not split or delete historical partitions. No future catch-all exists, so prolonged maintenance failure can eventually make booking inserts fail. Monitor the failure logs.

The new wrapper procedure installs on existing lab volumes on restart. `IF NOT EXISTS` does not replace edited routines; later procedure changes need an explicit migration. The profile does not migrate data from H2/PostgreSQL or convert an existing unpartitioned MySQL table. Do not delete the Docker volume unless you intend to erase the lab data.

#### 6. Run tests

With Docker running and Java 17 selected:

```bash
mvn test
```

The suite includes real MySQL and PostgreSQL partition tests, Kafka integration tests, and consumer unit tests. If Maven selects Java 25 on this Mac, explicitly select the installed Java 17 test runtime:

```bash
mvn -Djvm=/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home/bin/java test
```

See [the detailed MySQL partitioning lesson](docs/mysql-monthly-booking-partitions.md) for implementation details, limitations and maintenance examples.
