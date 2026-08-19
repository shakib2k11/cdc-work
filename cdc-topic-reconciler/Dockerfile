FROM maven:3.9.8-eclipse-temurin-17 AS build

WORKDIR /build
COPY pom.xml .
RUN mvn -B -DskipTests dependency:go-offline

COPY src ./src
RUN mvn -B -DskipTests package

FROM flink:1.19.1-java17

USER root
RUN mkdir -p /checkpoint-data /rocksdb \
    && chown -R flink:flink /checkpoint-data /rocksdb

COPY --from=build /build/target/cdc-topic-reconciler-1.0.0.jar /opt/flink/usrlib/cdc-topic-reconciler.jar

USER flink
