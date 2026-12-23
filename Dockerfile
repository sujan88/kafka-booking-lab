# Stage 1: Build the application using Maven and Java 17
FROM maven:3.9.12-eclipse-temurin-17 AS build

# Set the build directory
WORKDIR /build

# Copy Maven configuration into /build and
COPY pom.xml .
# Download dependencies before copying frequently changing source
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B dependency:go-offline

# Copy application source to /build/src
COPY src ./src
# Compile and package; tests run separately before image building
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -DskipTests package



# Stage 2: Create the application runtime image
FROM eclipse-temurin:17-jre

# Create an application group and user without a home directory
RUN groupadd --system booking-user \
    && useradd --system --gid booking-user --no-create-home booking-user

# Set the application directory
WORKDIR /app

# Copy the application built in Stage 1
COPY --from=build /build/target/kafka-booking-lab-0.0.1-SNAPSHOT.jar app.jar

# Start Java with limited permissions
USER booking-user

ENTRYPOINT ["java", "-jar", "app.jar"]