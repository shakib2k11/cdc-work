FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q clean package -DskipTests

FROM flink:1.19.3-scala_2.12-java17
USER root
RUN mkdir -p /opt/flink/usrlib /opt/flink/checkpoints /opt/flink/savepoints
COPY --from=build /build/target/general-ledger-slim-job-1.0.0.jar /opt/flink/usrlib/general-ledger-slim-job.jar
RUN chown -R flink:flink /opt/flink/usrlib /opt/flink/checkpoints /opt/flink/savepoints
USER flink
