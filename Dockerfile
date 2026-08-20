# =============================================================
# Multi-stage Docker build for the Spring Boot application.
#
# Stage 1 (build): Maven resolves dependencies and packages the fat JAR.
#   - pom.xml is copied first so the dependency layer is cached separately.
#   - Source changes don't invalidate the dependency cache.
#
# Stage 2 (runtime): Minimal JRE-only image (~90MB vs ~500MB for full JDK).
#   - Non-root user for least-privilege execution.
#   - JVM flags respect Docker CPU/memory limits (container-aware heap sizing).
# =============================================================

FROM maven:3.9-eclipse-temurin-17 AS build

WORKDIR /app

# Dependency layer — only re-fetched when pom.xml changes
COPY pom.xml .
RUN mvn dependency:resolve -q

COPY src ./src
RUN mvn package -DskipTests -q

# ---

FROM eclipse-temurin:17-jre-alpine

WORKDIR /app

# Least-privilege: run as non-root
RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

COPY --from=build /app/target/streaming-rag-*.jar app.jar

EXPOSE 8080

# -XX:+UseContainerSupport       — respect Docker CPU/memory limits (on by default in JDK 11+, explicit here)
# -XX:MaxRAMPercentage=75.0      — use up to 75% of container RAM for the JVM heap
# Profile and other config via SPRING_PROFILES_ACTIVE and env vars in docker-compose.yml
ENTRYPOINT ["java", \
  "-XX:+UseContainerSupport", \
  "-XX:MaxRAMPercentage=75.0", \
  "-jar", "app.jar"]
