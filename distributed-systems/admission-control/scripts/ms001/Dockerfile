FROM eclipse-temurin:17-jre-jammy
WORKDIR /app
COPY lib/ lib/
ENTRYPOINT ["java", "-Xms64m", "-Xmx256m", "-Xss256k", "-XX:ActiveProcessorCount=2", "-cp", "/app/lib/*"]
