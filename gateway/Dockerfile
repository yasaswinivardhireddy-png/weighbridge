# syntax=docker/dockerfile:1
# Packages target/gateway.jar, so run "mvn package" first.
FROM eclipse-temurin:21-jre AS layers
WORKDIR /src
COPY target/gateway.jar .
RUN java -Djarmode=tools -jar gateway.jar extract --layers --destination layers

FROM gcr.io/distroless/java21-debian12:nonroot
WORKDIR /app
# Libraries change rarely and the application often, so they are separate layers.
COPY --from=layers /src/layers/dependencies/ ./
COPY --from=layers /src/layers/spring-boot-loader/ ./
COPY --from=layers /src/layers/snapshot-dependencies/ ./
COPY --from=layers /src/layers/application/ ./
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-XX:+ExitOnOutOfMemoryError", "-jar", "gateway.jar"]
