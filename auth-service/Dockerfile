FROM maven:4.0.0-rc-7-eclipse-temurin-25-noble as builder

WORKDIR /app

COPY pom.xml .

RUN mvn dependency:go-offline -B

COPY src ./src

RUN mvn clean package -DskipTests

FROM openjdk:28-ea-trixie as runner

WORKDIR /app

COPY --from=builder ./app/target/auth-service.jar ./app.jar

EXPOSE 4005

ENTRYPOINT ["java","-jar","app.jar"]