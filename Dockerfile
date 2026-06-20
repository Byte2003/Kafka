# Multi-stage Dockerfile for building and running the Spring Boot application
# Build stage: use Maven with JDK 21 to compile and package the application
### Simple Dockerfile that expects the application JAR to be built on the host
### Build the JAR locally before building the image:
###   ./mvnw -DskipTests package
### then build the image:
###   docker build -t kafkafundamental-app:latest .

## Use a Temurin JDK base image which is widely available on Docker Hub
## Alternatives if needed: `eclipse-temurin:21-jdk-jammy`, `amazoncorretto:21`
FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]

