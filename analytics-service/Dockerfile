FROM maven:4.0.0-rc-7-eclipse-temurin-25-noble as builder

WORKDIR /app

COPY pom.xml .

RUN mvn dependency:go-offline -B

COPY src ./src

RUN mvn clean package -DskipTests

FROM openjdk:28-ea-trixie as runner

WORKDIR /app

COPY --from=builder ./app/target/analytics-service.jar ./app.jar

EXPOSE 4002

ENTRYPOINT ["java","-jar","app.jar"]