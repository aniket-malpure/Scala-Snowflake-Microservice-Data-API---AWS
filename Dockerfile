# ─────────────────────────────────────────────────────────────────────────────
# Stage 1: Build – Maven + Scala compile to fat JAR
# ─────────────────────────────────────────────────────────────────────────────
FROM eclipse-temurin:11-jdk-alpine AS builder

WORKDIR /build

# Cache Maven dependencies layer separately
COPY pom.xml .
RUN apk add --no-cache maven && \
    mvn dependency:go-offline -B -q

# Compile and package
COPY src ./src
RUN mvn package -DskipTests -B -q && \
    mv target/scala-snowflake-microservice-1.0.0.jar app.jar

# ─────────────────────────────────────────────────────────────────────────────
# Stage 2: Runtime – minimal JRE image
# ─────────────────────────────────────────────────────────────────────────────
FROM eclipse-temurin:11-jre-alpine AS runtime

LABEL maintainer="data-platform@apptio.com"
LABEL version="1.0.0"
LABEL description="Scala Snowflake Microservice Data API"

WORKDIR /app

# Non-root user for security
RUN addgroup -S appgroup && adduser -S appuser -G appgroup && \
    mkdir -p /var/log/dataapi && chown appuser:appgroup /var/log/dataapi

COPY --from=builder /build/app.jar app.jar
COPY src/main/resources/application.conf config/application.conf
COPY src/main/resources/logback.xml      config/logback.xml

USER appuser

EXPOSE 8080

# Kubernetes liveness probe endpoint
HEALTHCHECK --interval=30s --timeout=10s --start-period=40s --retries=3 \
  CMD wget -qO- http://localhost:8080/health || exit 1

ENTRYPOINT ["java", \
  "-server", \
  "-XX:+UseG1GC", \
  "-XX:MaxRAMPercentage=75.0", \
  "-XX:+ExitOnOutOfMemoryError", \
  "-XX:+HeapDumpOnOutOfMemoryError", \
  "-XX:HeapDumpPath=/var/log/dataapi/heapdump.hprof", \
  "-Dlogback.configurationFile=/app/config/logback.xml", \
  "-Dconfig.file=/app/config/application.conf", \
  "-jar", "app.jar"]
