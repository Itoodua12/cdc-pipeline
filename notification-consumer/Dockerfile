# syntax=docker/dockerfile:1.6

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml .
COPY common/pom.xml common/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY notification-consumer/pom.xml notification-consumer/pom.xml
RUN mvn -pl common,notification-consumer -am dependency:go-offline -B || true

COPY common/src common/src
COPY notification-consumer/src notification-consumer/src
RUN mvn -pl notification-consumer -am clean package -DskipTests -B

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /workspace/notification-consumer/target/notification-consumer-*.jar /app/app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
