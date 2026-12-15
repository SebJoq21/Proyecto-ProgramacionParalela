# Etapa 1: Compilacion con JDK 21 (100% Java puro, sin frameworks)
FROM eclipse-temurin:21-jdk AS builder
WORKDIR /app

COPY src ./src
RUN mkdir -p out && \
    find src/main/java -name "*.java" > sources.txt && \
    javac -encoding UTF-8 -d out @sources.txt && \
    rm -f sources.txt

# Etapa 2: Imagen de ejecucion ligera
FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=builder /app/out ./out
COPY web ./web
COPY dataset ./dataset
RUN mkdir -p dataset storage/data storage/metadata storage/indexes

ENV PORT=8080
ENV LSDFS_BASE_DIR=/app
EXPOSE 8080

# Se recomienda montar volumenes en /app/dataset y /app/storage para persistencia en la nube
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-cp", "out", "lsdfs.Main"]
