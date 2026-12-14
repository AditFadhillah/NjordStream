FROM eclipse-temurin:21-jre

WORKDIR /app
COPY ais-ingestion-service/target/ais-ingestion-service.jar app.jar

ENTRYPOINT ["java", "-jar", "app.jar"]
