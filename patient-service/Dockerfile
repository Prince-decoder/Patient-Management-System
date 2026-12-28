FROM maven:4.0.0-rc-7-eclipse-temurin-25-noble AS builder

WORKDIR /app

COPY pom.xml .

RUN mvn dependency:go-offline -B

COPY src ./src

RUN mvn clean package -DskipTests

FROM eclipse-temurin:25-jre-noble AS runner

WORKDIR /app

COPY --from=builder ./app/target/patient-service.jar ./app.jar

EXPOSE 4000

ENTRYPOINT ["java","-jar","app.jar"]