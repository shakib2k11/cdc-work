# syntax=docker/dockerfile:1.7
FROM maven:3.9.8-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -DskipTests package

FROM flink:1.19.1-java17
USER root
RUN mkdir -p /opt/flink/usrlib /opt/flink/checkpoints /opt/flink/savepoints
COPY --from=build /build/target/general-ledger-slim-job-1.0.0.jar /opt/flink/usrlib/general-ledger-slim-job.jar
RUN chown -R flink:flink /opt/flink/usrlib /opt/flink/checkpoints /opt/flink/savepoints
USER flink
