# Patient Management System

A containerized, multi-service **Patient Management System** built with **Java 25**, **Spring Boot 4.2.0**, **Spring Cloud Gateway (WebFlux)**, **gRPC + Protocol Buffers**, **Apache Kafka (KRaft mode)**, **JWT Authentication**, **PostgreSQL 16**, **Springdoc OpenAPI**, and **REST Assured** integration testing.

Every technical detail in this document is verified directly against the repository source code, Maven build descriptors, Dockerfiles, Compose configuration, Git commit history (`c1854cd` → `ad0dded`), Git release tags (`v1.0.1` → `v2.0.0`), and GitHub Pull Requests ([PR #1](https://github.com/Prince-decoder/Patient-Management-System/pull/1), [PR #2](https://github.com/Prince-decoder/Patient-Management-System/pull/2)).

---

## Table of Contents

1. [Architecture & Request Flow](#1-architecture--request-flow)
2. [Tools, Runtimes & Infrastructure Stack](#2-tools-runtimes--infrastructure-stack)
3. [Service Dependencies & Why Each Is Used](#3-service-dependencies--why-each-is-used)
4. [Spring OpenAPI / Swagger Documentation](#4-spring-openapi--swagger-documentation)
5. [Inter-Service Communication Mechanisms](#5-inter-service-communication-mechanisms)
6. [Kafka Producer & Consumer Implementation](#6-kafka-producer--consumer-implementation)
7. [API Gateway Configuration & Filtering](#7-api-gateway-configuration--filtering)
8. [JWT Token Generation & Validation (`auth-service`)](#8-jwt-token-generation--validation-auth-service)
9. [Endpoint Testing with REST Assured](#9-endpoint-testing-with-rest-assured)
10. [Detailed Reference of Every Service & Container](#10-detailed-reference-of-every-service--container)
11. [Git & GitHub Development History](#11-git--github-development-history)
12. [Running & Verifying Locally](#12-running--verifying-locally)

---

## 1. Architecture & Request Flow

### Container & Network Topology

All application services, databases, and the Kafka broker communicate over a shared Docker bridge network named `internal` defined in [`docker-compose.yaml`](docker-compose.yaml).

```mermaid
flowchart LR
    Client["Client / REST Assured"] -->|"HTTP :4004"| GW["api-gateway (:4004)"]

    GW -->|"POST /auth/** (StripPrefix=1)"| Auth["auth-service (:4005 internal)"]
    GW -->|"GET /validate (WebClient + Bearer JWT)"| Auth
    GW -->|"JwtValidation + /api/patients/** (StripPrefix=1)"| Patient["patient-service (:4000 internal)"]

    Auth -->|"JDBC :5432"| AuthDB[("auth-service-db<br/>Postgres 16 (host :5001)")]
    Patient -->|"JDBC :5432"| PatientDB[("patient-service-db<br/>Postgres 16 (host :5000)")]

    Patient -->|"Synchronous gRPC :9001<br/>BillingService.CreateBillingAccount"| Billing["billing-service<br/>HTTP :4001 | gRPC :9001"]
    Patient -->|"Async Protobuf byte[]<br/>Topic: patient"| Kafka["Apache Kafka KRaft<br/>internal :9092 | host :9094"]
    Kafka -->|"@KafkaListener<br/>groupId: analytics-service"| Analytics["analytics-service (:4002)"]
```

### End-to-End Request Sequence (`Login` → `Create Patient`)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client / REST Assured
    participant G as api-gateway (:4004)
    participant A as auth-service (:4005)
    participant P as patient-service (:4000)
    participant DB as patient-service-db (:5432)
    participant B as billing-service (:9001)
    participant K as Kafka Broker (:9092)
    participant AN as analytics-service (:4002)

    C->>G: POST /auth/login {email, password}
    G->>A: POST /login (StripPrefix=1, no JWT filter)
    A->>A: BCrypt match & HMAC-SHA256 sign JWT (10h TTL)
    A-->>C: 200 OK {token}

    C->>G: POST /api/patients/add + Authorization: Bearer <token>
    G->>A: WebClient GET /validate (Authorization header)
    A-->>G: 200 OK (valid signature & non-expired)
    G->>P: POST /patients/add (StripPrefix=1)
    P->>DB: Check existsByEmail & save Patient (UUID + @CreationTimestamp)
    P->>B: gRPC CreateBillingAccount(patientId, name, email)
    B-->>P: BillingResponse(accountId="1234", status="ACTIVE")
    P->>K: KafkaTemplate.send("patient", PatientEvent.toByteArray())
    P-->>C: 202 Accepted (PatientDTO)
    K-->>AN: @KafkaListener consumeEvent(byte[]) -> PatientEvent.parseFrom(...)
```

---

## 2. Tools, Runtimes & Infrastructure Stack

| Tool / Technology | Exact Version / Image | Where Used | Purpose in the System |
| :--- | :--- | :--- | :--- |
| **Java** | `25` (`<java.version>25</java.version>`) | All 6 Maven modules | Source/target language compilation (also OpenJDK `25.0.5.1` verified in Surefire test reports) |
| **Maven & Wrapper** | `./mvnw`, `maven:4.0.0-rc-7-eclipse-temurin-25-noble` | All services & Docker builder stage | Dependency resolution, Protobuf compilation, JAR packaging |
| **Container Runtime JDK** | `openjdk:28-ea-trixie` | All 5 service `Dockerfile`s (`runner` stage) | Lightweight runtime image executing `java -jar app.jar` |
| **Spring Boot** | `4.2.0` (`spring-boot-starter-parent`) | All 5 microservices | Core WebMVC, Data JPA, Validation, Security, Kafka, and native gRPC starters |
| **Spring Cloud** | `2026.0.0` (`spring-cloud-dependencies`) | `api-gateway` | Reactive WebFlux API Gateway routing and filter pipeline |
| **PostgreSQL** | `postgres:16` | `patient-service-db`, `auth-service-db` | Database-per-service persistence with Docker volumes and `pg_isready` healthchecks |
| **H2 Database** | Managed by Spring Boot `4.2.0` | `patient-service`, `auth-service` | Used in initial local development (`37707a3`–`485b89e`) before switching to PostgreSQL (`55f1bc4`) |
| **Apache Kafka** | `apache/kafka:latest` | `kafka-server` container | Single-node **KRaft** broker + controller (`broker,controller`, no Zookeeper) |
| **gRPC & Protocol Buffers** | `proto3`, `protobuf-java:4.36.2`, `protobuf-maven-plugin` | `patient-service`, `billing-service`, `analytics-service` | Strongly-typed binary contracts for RPC (`BillingService`) and events (`PatientEvent`) |
| **JJWT** | `io.jsonwebtoken:jjwt-*` `0.13.0` | `auth-service` | HMAC-SHA JWT token signing and signature/expiration parsing |
| **Spring Security** | Managed by Spring Boot `4.2.0` | `auth-service` | HTTP security filter chain configuration and `BCryptPasswordEncoder` |
| **Springdoc OpenAPI** | `springdoc-openapi-starter-webmvc-ui:3.2.1` | `patient-service`, `billing-service`, `auth-service` | OpenAPI 3 JSON generation (`/v3/api-docs`) and Swagger UI |
| **Project Lombok** | Managed by Spring Boot `4.2.0` | All 5 microservices | Compile-time `@Data`, `@Slf4j`, `@AllArgsConstructor`, `@NoArgsConstructor` |
| **REST Assured & JUnit** | `rest-assured:6.3.0`, `junit-jupiter:6.1.3` | `integration-tests` | HTTP integration test assertions through `api-gateway` (`http://localhost:4004/`) |
| **Maven Surefire** | `3.5.3` | `integration-tests` | Executes JUnit Jupiter suites and produces test reports |
| **Docker & Compose** | Multi-stage Dockerfiles + `docker-compose.yaml` | Root + all 5 services | Image builds (`ashutoshdocker91/*:latest`) and full-stack orchestration |
| **Git & GitHub** | `Prince-decoder/Patient-Management-System` | Repository | Version control, PR merges (`#1`, `#2`), and release tags (`v1.0.1`–`v2.0.0`) |

### Multi-Stage Docker Build Pattern
All five service `Dockerfile`s ([`patient-service/Dockerfile`](patient-service/Dockerfile), [`billing-service/Dockerfile`](billing-service/Dockerfile), [`analytics-service/Dockerfile`](analytics-service/Dockerfile), [`auth-service/Dockerfile`](auth-service/Dockerfile), [`api-gateway/Dockerfile`](api-gateway/Dockerfile)) follow a two-stage build:
1. **Builder stage (`maven:4.0.0-rc-7-eclipse-temurin-25-noble`)**: Copies `pom.xml`, caches dependencies via `RUN mvn dependency:go-offline -B`, copies `src`, and compiles + packages via `RUN mvn clean package -DskipTests`. Each POM sets `<finalName>` (e.g., `patient-service.jar`) so the output filename is deterministic.
2. **Runner stage (`openjdk:28-ea-trixie`)**: Copies only the packaged JAR into `app.jar`, exposes the service port(s), and runs `ENTRYPOINT ["java","-jar","app.jar"]`.

---

## 3. Service Dependencies & Why Each Is Used

### `patient-service` ([`patient-service/pom.xml`](patient-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Exposes REST endpoints under `/patients` (`PatientController`) |
| Spring Data JPA | `org.springframework.boot:spring-boot-starter-data-jpa` | ORM mapping for `Patient` entity and derived queries (`existsByEmail`, `existsByEmailAndIdNot`) |
| Bean Validation | `org.springframework.boot:spring-boot-starter-validation` | Validates `PatientRequestDTO` fields (`@NotBlank`, `@Email`, `@Size`) with `@Valid` |
| PostgreSQL Driver | `org.postgresql:postgresql` (`runtime`) | Connects to `patient-service-db` (`jdbc:postgresql://patient-service-db:5432/db`); replaced H2 in commit `55f1bc4` |
| H2 & H2 Console | `com.h2database:h2`, `spring-boot-h2console` | Added in commit `37707a3` for early in-memory local testing before Postgres migration |
| DevTools | `org.springframework.boot:spring-boot-devtools` (`optional`) | Fast restarts during local development |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | Generates getters/setters/constructors and `@Slf4j` in `GlobalExceptionHandler` and `KafkaProducer` |
| OpenAPI UI | `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` | Generates `/v3/api-docs` and Swagger UI for Patient endpoints (commit `7969c5a`) |
| gRPC Client & Server | `spring-boot-starter-grpc-client`, `spring-boot-starter-grpc-server` | Supplies gRPC/Netty client channel & stub classes used by `BillingServiceGrpcClient` (commit `d56e388`) |
| Annotations API | `org.apache.tomcat:annotations-api:6.0.53` (`provided`) | Provides `javax.annotation.Generated` needed by Protobuf/gRPC generated code |
| Spring Kafka | `org.springframework.boot:spring-boot-starter-kafka` | Provides `KafkaTemplate<String, byte[]>` for `KafkaProducer` (commit `293fc3c`) |
| Test Starters | `spring-boot-starter-{data-jpa,validation,webmvc}-test` (`test`) | Spring Boot test slices |
| Protobuf Plugin | `io.github.ascopes:protobuf-maven-plugin` | Compiles `billing_service.proto` and `patient_event.proto` into Java classes during Maven `compile` |

### `billing-service` ([`billing-service/pom.xml`](billing-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Runs HTTP web context on port `4001` |
| OpenAPI UI | `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` | OpenAPI documentation support on port `4001` |
| Native gRPC Server | `org.springframework.boot:spring-boot-starter-grpc-server` | Exposes `@GrpcService` (`BillingGrpcService`) on port `9001` |
| Annotations API | `org.apache.tomcat:annotations-api:6.0.53` (`provided`) | Compilation support for `@Generated` in gRPC generated stubs |
| PostgreSQL Driver | `org.postgresql:postgresql` (`runtime`) | Included in base service dependencies for future persistence |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | `@Slf4j` logging in `BillingGrpcService` |
| WebMVC Test | `org.springframework.boot:spring-boot-starter-webmvc-test` (`test`) | Context smoke testing |
| Protobuf Plugin | `io.github.ascopes:protobuf-maven-plugin` | Generates `BillingServiceGrpc`, `BillingRequest`, and `BillingResponse` from `billing_service.proto` |

> **Git History Note (`1d89ae8`):** Initially (commit `f05c34c`), `billing-service` declared third-party `net.devh:grpc-spring-boot-starter:3.1.0.RELEASE` alongside explicit `io.grpc:grpc-netty-shaded:1.86.0`, `grpc-protobuf:1.86.0`, `grpc-stub:1.86.0`, and `protobuf-java:4.36.2`. In commit `1d89ae8`, these were replaced by Spring Boot `4.2.0`'s native BOM-managed `spring-boot-starter-grpc-server` and `io.github.ascopes:protobuf-maven-plugin` so proto classes regenerate automatically on every build.

### `analytics-service` ([`analytics-service/pom.xml`](analytics-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Spring Kafka | `org.springframework.boot:spring-boot-starter-kafka` | Enables `@KafkaListener` in `KafkaConsumer` to consume topic `patient` (commit `0cfe13b`) |
| Protobuf Runtime | `com.google.protobuf:protobuf-java:4.36.2` | Provides `PatientEvent.parseFrom(byte[])` and `InvalidProtocolBufferException` (commit `5221440`) |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Hosts Spring Boot web application on port `4002` |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | `@Slf4j` logging in `KafkaConsumer` |
| Test Starters | `spring-boot-starter-{kafka,webmvc}-test` (`test`) | Application context and Kafka test support |
| Protobuf Plugin | `io.github.ascopes:protobuf-maven-plugin` | Compiles `patient_event.proto` into `patient.events.PatientEvent` |

### `auth-service` ([`auth-service/pom.xml`](auth-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Spring Security | `org.springframework.boot:spring-boot-starter-security` | Configures `SecurityFilterChain` and `BCryptPasswordEncoder` (commit `ad573e1`) |
| JJWT (`api`, `impl`, `jackson`) | `io.jsonwebtoken:jjwt-{api,impl,jackson}:0.13.0` | Signs and validates HMAC-SHA JWT tokens in `JwtUtil`; `impl` and `jackson` are `runtime` scoped |
| Spring Data JPA | `org.springframework.boot:spring-boot-starter-data-jpa` | Maps `User` entity to `users` table and powers `UserRepository.findByEmail` |
| PostgreSQL Driver | `org.postgresql:postgresql` (`runtime`) | Connects to `auth-service-db` (`jdbc:postgresql://auth-service-db:5432/auth`) |
| H2 & H2 Console | `com.h2database:h2` (`runtime`), `spring-boot-h2console` | Optional local in-memory database and web console |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Exposes `POST /login` and `GET /validate` on port `4005` |
| OpenAPI UI | `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` | Exposes `/v3/api-docs` and Swagger UI for auth endpoints |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | `@Data`, `@NoArgsConstructor`, `@AllArgsConstructor` on `User`, `LoginRequestDTO`, `LoginResponseDTO` |
| Test Starters | `spring-boot-starter-{data-jpa,security,webmvc}-test` (`test`) | Test dependencies (starter test class was removed in `1fe5346`) |

### `api-gateway` ([`api-gateway/pom.xml`](api-gateway/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Gateway Server WebFlux | `org.springframework.cloud:spring-cloud-starter-gateway-server-webflux` | Non-blocking reactive API gateway (`spring-cloud.version: 2026.0.0`) added in `4c29fd1` |
| WebClient | `org.springframework.boot:spring-boot-starter-webclient` | Reactive HTTP client used by `JwtValidationGatewayFilterFactory` to call `auth-service` `/validate` (commit `1d77384`) |
| Test Starters | `spring-boot-starter-test`, `io.projectreactor:reactor-test` (`test`) | Reactive unit testing support |

### `integration-tests` ([`integration-tests/pom.xml`](integration-tests/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| REST Assured | `io.rest-assured:rest-assured` (via `rest-assured-bom:6.3.0`, `test`) | Fluent `given().when().then()` HTTP client and Hamcrest response assertions (commit `023f775`) |
| JUnit Jupiter | `org.junit.jupiter:junit-jupiter:6.1.3` (`test`) | Provides `@BeforeAll` and `@Test` lifecycle |
| Surefire Plugin | `org.apache.maven.plugins:maven-surefire-plugin:3.5.3` | Discovers and runs `*Test.java` suites and emits XML/TXT reports |

---

## 4. Spring OpenAPI / Swagger Documentation

OpenAPI 3 documentation is powered by `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` across `patient-service`, `auth-service`, and `billing-service`.

### Controller Annotations

1. **`patient-service`** — [`PatientController.java`](patient-service/src/main/java/com/ashu/patientservice/Controller/PatientController.java) (commit `c6546d1`):
   - Class-level `@Tag(name = "Patient", description = "API for managing Patients")`
   - Endpoint-level `@Operation` summaries:
     - `@GetMapping("findAll")` → `@Operation(summary = "get all patients")`
     - `@PostMapping("add")` → `@Operation(summary = "adding patient")`
     - `@PutMapping("{id}/update")` → `@Operation(summary = "updating the patient details")`
     - `@DeleteMapping("{id}/delete")` → `@Operation(summary = "deleting patients")`
2. **`auth-service`** — [`AuthController.java`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java):
   - `@PostMapping("/login")` → `@Operation(summary = "for generation of tokken")`
   - `@GetMapping("/validate")` → `@Operation(summary = "Validate token")`

### Gateway Routing for OpenAPI Docs

Because `patient-service` (`4000`) and `auth-service` (`4005`) are not exposed to the host in `docker-compose.yaml`, `api-gateway` exposes dedicated unauthenticated rewrite routes in [`api-gateway/src/main/resources/application.yml`](api-gateway/src/main/resources/application.yml):

- **Patient API Docs** (commit `17f7361`):
  - Gateway URL: `GET http://localhost:4004/api-docs/patients`
  - Filter: `RewritePath=/api-docs/patients,/v3/api-docs` → proxies to `http://patient-service:4000/v3/api-docs`
- **Auth API Docs** (commit `9ef36f4`):
  - Gateway URL: `GET http://localhost:4004/api-docs/auth`
  - Filter: `RewritePath= /api-docs/auth,/v3/api-docs` → proxies to `http://auth-service:4005/v3/api-docs`

---

## 5. Inter-Service Communication Mechanisms

The architecture intentionally pairs **three communication styles** based on latency, coupling, and consistency requirements:

| Communication Path | Mechanism | Protocol / Format | Sync vs Async | Coupling |
| :--- | :--- | :--- | :--- | :--- |
| `patient-service` → `billing-service` | gRPC Blocking Stub (`9001`) | HTTP/2 + Protobuf (`BillingService`) | Synchronous | Tight request/response RPC |
| `patient-service` → `analytics-service` | Apache Kafka (`9092`) | TCP binary + Protobuf (`PatientEvent`) | Asynchronous | Loose pub/sub via topic `patient` |
| `api-gateway` → `auth-service` | Spring WebFlux `WebClient` (`4005`) | HTTP/1.1 (`GET /validate`) | Synchronous (non-blocking I/O) | Gateway filter delegation |
| `api-gateway` → `patient-service` / `auth-service` | Spring Cloud Gateway Routing | HTTP reverse proxy (`StripPrefix=1`) | Synchronous (non-blocking I/O) | Edge routing |

### Synchronous gRPC Implementation (`patient-service` ↔ `billing-service`)

1. **Shared `.proto` Contract**:
   Both [`billing-service/src/main/proto/billing_service.proto`](billing-service/src/main/proto/billing_service.proto) (commit `4735f23`) and [`patient-service/src/main/proto/billing_service.proto`](patient-service/src/main/proto/billing_service.proto) (commit `7676361`) define the identical schema:
   ```proto
   syntax= "proto3";

   option java_multiple_files = true;
   option  java_package = "billing";

   service BillingService{
     rpc CreateBillingAccount (BillingRequest) returns (BillingResponse);
   }

   message BillingRequest{
     string patientId= 1;
     string name=2;
     string email=3;
   }

   message BillingResponse{
     string accountId=1;
     string status=2;
   }
   ```
   Running `mvn compile` invokes `io.github.ascopes:protobuf-maven-plugin` to generate `billing.BillingServiceGrpc`, `billing.BillingRequest`, and `billing.BillingResponse`.

2. **Server Side (`billing-service`)**:
   - [`billing-service/src/main/resources/application.properties`](billing-service/src/main/resources/application.properties) binds HTTP to `4001` and the gRPC server to `spring.grpc.server.port=9001` (commit `67b3861`).
   - [`BillingGrpcService.java`](billing-service/src/main/java/com/ashu/billingservice/grpc/BillingGrpcService.java) (commit `5db9090`) is annotated with `@GrpcService` and extends `BillingServiceGrpc.BillingServiceImplBase`:
     - Overrides `createBillingAccount(BillingRequest billingRequest, StreamObserver<BillingResponse> responseObserver)`.
     - Logs the incoming request, constructs `BillingResponse` (`accountId = "1234"`, `status = "ACTIVE"`), emits the response via `responseObserver.onNext(response)`, and closes the stream via `responseObserver.onCompleted()`.

3. **Client Side (`patient-service`)**:
   - [`BillingServiceGrpcClient.java`](patient-service/src/main/java/com/ashu/patientservice/grpc/BillingServiceGrpcClient.java) (commit `11844d2`) injects:
     - `@Value("${billing.service.address:localhost}") String serverAddress`
     - `@Value("${billing.service.grpc.port:9001}") int serverPort`
     - In Docker Compose, these are overridden by `BILLING_SERVICE_ADDRESS: billing-service` and `BILLING_SERVICE_GRPC_PORT: 9001` (commit `b7b6af6`).
   - Opens a `ManagedChannel` using `ManagedChannelBuilder.forAddress(serverAddress, serverPort).usePlaintext().build()` and initializes `BillingServiceGrpc.newBlockingStub(managedChannel)`.
   - `createBillingAccount(String patientId, String name, String email)` builds a `BillingRequest`, executes `blockingStub.createBillingAccount(request)`, logs the response, and returns `BillingResponse`.
   - Invoked synchronously inside [`PatientService.setPatient(...)`](patient-service/src/main/java/com/ashu/patientservice/Service/PatientService.java#L52-L64) immediately after saving the `Patient` entity (commit `b13c2d2`).

### Reactive HTTP Client (`api-gateway` → `auth-service`)

[`JwtValidationGatewayFilterFactory.java`](api-gateway/src/main/java/com/ashu/apigateway/filter/JwtValidationGatewayFilterFactory.java) constructs a `WebClient` with `.baseUrl(authServiceUrl)` (injected via `@Value("${auth.service.url}")`, set to `http://auth-service:4005` in `docker-compose.yaml`) and executes:
```java
return webClient.get()
        .uri("validate")
        .header(HttpHeaders.AUTHORIZATION, token)
        .retrieve()
        .toBodilessEntity()
        .then(chain.filter(exchange));
```
If `auth-service` responds with `200 OK`, the filter chain proceeds to `patient-service`. If `auth-service` responds with `401 Unauthorized`, `WebClientResponseException.Unauthorized` is intercepted by [`JwtValidationException.java`](api-gateway/src/main/java/com/ashu/apigateway/Exception/JwtValidationException.java).

---

## 6. Kafka Producer & Consumer Implementation

### Kafka KRaft Broker Setup ([`docker-compose.yaml`](docker-compose.yaml#L91-L110))

Kafka runs via `apache/kafka:latest` (container name `kafka-server`) in **KRaft mode** (combined broker + controller, no Zookeeper):
- `KAFKA_NODE_ID: 0`, `KAFKA_PROCESS_ROLES: broker,controller`, `KAFKA_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093`, `KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER`
- **Listeners**:
  - `PLAINTEXT://kafka:9092` — internal Docker network traffic (`patient-service` and `analytics-service`)
  - `EXTERNAL://localhost:9094` — host-machine traffic (configured in `patient-service/src/main/resources/application.properties` for local execution)
- Single-node replication settings: `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`, `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1`, `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0`.

### Protobuf Event Contract (`patient_event.proto`)

Identical schemas live in [`patient-service/src/main/proto/patient_event.proto`](patient-service/src/main/proto/patient_event.proto) (commit `bffe332`) and [`analytics-service/src/main/proto/patient_event.proto`](analytics-service/src/main/proto/patient_event.proto) (commit `6df04ab`):
```proto
syntax = "proto3";

package patient.events;
option java_multiple_files= true;

message PatientEvent{
  string patientId = 1;
  string name = 2;
  string email = 3;
  string event_type = 4;
}
```

### Producer (`patient-service`)

- **Properties** ([`patient-service/src/main/resources/application.properties`](patient-service/src/main/resources/application.properties#L20-L22), commit `54f29f4`):
  - `spring.kafka.bootstrap-servers=localhost:9094` (overridden in Docker Compose by `SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092`)
  - `spring.kafka.producer.key-serializer= org.apache.kafka.common.serialization.StringSerializer`
  - `spring.kafka.producer.value-serializer= org.apache.kafka.common.serialization.ByteArraySerializer`
- **Code** ([`KafkaProducer.java`](patient-service/src/main/java/com/ashu/patientservice/kafka/KafkaProducer.java), commit `cb1d01b`):
  - Constructor-injects `KafkaTemplate<String, byte[]>`.
  - `sendEvent(Patient patient)` constructs `PatientEvent` with `patientId`, `name`, `email`, and `eventType = "Patient_Created"`.
  - Calls `kafkaTemplate.send("patient", event.toByteArray())` inside a `try/catch` block (logging `"Error sending event : {}"` on failure).
  - Triggered at the end of `PatientService.setPatient(...)` after DB save and gRPC billing account creation (commit `657c3a9`).

### Consumer (`analytics-service`)

- **Properties** ([`analytics-service/src/main/resources/application.properties`](analytics-service/src/main/resources/application.properties#L5-L7), commit `4c6410e`):
  - `spring.kafka.bootstrap-servers= localhost:9092` (also passed as `SPRING_KAFKA_BOOTSTRAP_SERVERS : kafka:9092` in Docker Compose)
  - `spring.kafka.consumer.key-deserializer= org.apache.kafka.common.serialization.StringDeserializer`
  - `spring.kafka.consumer.value-deserializer= org.apache.kafka.common.serialization.ByteArrayDeserializer`
- **Code** ([`KafkaConsumer.java`](analytics-service/src/main/java/com/ashu/analyticsservice/Kafka/KafkaConsumer.java), commit `d704579`):
  - `@KafkaListener(topics="patient", groupId = "analytics-service")` on `consumeEvent(byte[] event)`.
  - Deserializes the raw byte array using `PatientEvent.parseFrom(event)`.
  - Logs `[PatientId=..., PatientName=..., PatientEmail=..., EventType=...]` via SLF4J, catching `InvalidProtocolBufferException`.

---

## 7. API Gateway Configuration & Filtering

`api-gateway` runs on port `4004` using Spring Cloud Gateway Server WebFlux (converted from `.properties` to `.yml` in commit `459cc59`).

### Routes ([`api-gateway/src/main/resources/application.yml`](api-gateway/src/main/resources/application.yml))

| Route ID | Predicate | Downstream URI | Filters | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `auth-service-route` | `Path=/auth/**` | `http://auth-service:4005` | `StripPrefix=1` | Routes `/auth/login` → `/login` and `/auth/validate` → `/validate` without requiring a token beforehand (commit `9ef36f4`) |
| `patient-service-route` | `Path=/api/patients/**` | `http://patient-service:4000` | `StripPrefix=1`, `JwtValidation` | Strips `/api` (`/api/patients/**` → `/patients/**`) and enforces JWT validation before forwarding |
| `api-docs-patient-route` | `Path=/api-docs/patients` | `http://patient-service:4000` | `RewritePath=/api-docs/patients,/v3/api-docs` | Exposes `patient-service` OpenAPI spec publicly |
| `api-docs-auth-route` | `Path= /api-docs/auth` | `http://auth-service:4005` | `RewritePath= /api-docs/auth,/v3/api-docs` | Exposes `auth-service` OpenAPI spec publicly |

### Custom `JwtValidation` Filter & Exception Handler

- **[`JwtValidationGatewayFilterFactory.java`](api-gateway/src/main/java/com/ashu/apigateway/filter/JwtValidationGatewayFilterFactory.java)** (commit `bcfb6fd`):
  - Named so Spring Cloud Gateway matches the route filter key `JwtValidation` (strip `GatewayFilterFactory` suffix).
  - Extracts `HttpHeaders.AUTHORIZATION` from the incoming `ServerWebExchange`.
  - Rejects missing or non-`Bearer ` headers early with `HttpStatus.UNAUTHORIZED` (`401`) and `exchange.getResponse().setComplete()`.
  - Delegates validation of well-formed `Bearer <token>` headers to `auth-service`'s `/validate` endpoint via reactive `WebClient`.
- **[`JwtValidationException.java`](api-gateway/src/main/java/com/ashu/apigateway/Exception/JwtValidationException.java)** (commit `67ca230`):
  - `@RestControllerAdvice` catching `WebClientResponseException.Unauthorized` and converting it into an HTTP `401 Unauthorized` response (`Mono<Void>`) on `ServerWebExchange`.

### Port Isolation in Docker Compose
In commits `6e8594a` (`v1.0.2`) and `692d0ba`, direct host port mappings on `patient-service` (`4000:4000`) and `auth-service` (`4005:4005`) were commented out in `docker-compose.yaml` so clients must traverse `api-gateway` on port `4004`.

---

## 8. JWT Token Generation & Validation (`auth-service`)

### 1. Spring Security & Password Hashing ([`SecurityConfig.java`](auth-service/src/main/java/com/ashu/authservice/Config/SecurityConfig.java))
- Configures `SecurityFilterChain` with `.authorizeHttpRequests(...anyRequest().permitAll())` and `.csrf(AbstractHttpConfigurer::disable)` (commit `ad573e1`) so `/login` and `/validate` accept stateless JSON/REST requests without form login or CSRF tokens, while authentication enforcement on downstream routes is handled at `api-gateway`.
- Registers `@Bean PasswordEncoder passwordEncoder()` returning `new BCryptPasswordEncoder()`.

### 2. Secret Key Derivation ([`JwtUtil.java`](auth-service/src/main/java/com/ashu/authservice/Utill/JwtUtil.java))
- Constructor injects `@Value("${jwt.secret}") String secret` (provided in `docker-compose.yaml` via `JWT_SECRET: BpyYhUYFxHnEhK5I00y3TLDJz3qkhjFEpPdQ6pJsG6q`).
- Decodes the Base64 secret string using `Base64.getDecoder().decode(secret.getBytes(StandardCharsets.UTF_8))` and constructs an HMAC-SHA `SecretKey` via `Keys.hmacShaKeyFor(keyBytes)` (commit `862d958`).

### 3. Token Generation Flow (`POST /login`)
1. [`AuthController.login`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java#L22-L35) validates [`LoginRequestDTO`](auth-service/src/main/java/com/ashu/authservice/DTO/LoginRequestDTO.java) (`email`: `@Email`, `@NotBlank`; `password`: `@NotBlank`, `@Size(min = 8)`).
2. [`AuthService.authenticate`](auth-service/src/main/java/com/ashu/authservice/Service/AuthService.java#L32-L39) (commit `bdbfb64`):
   - Queries [`UserService.findByEmail`](auth-service/src/main/java/com/ashu/authservice/Service/UserService.java) → [`UserRepository.findByEmail`](auth-service/src/main/java/com/ashu/authservice/Repository/UserRepository.java).
   - Verifies raw password against stored BCrypt hash using `passwordEncoder.matches(loginRequestDTO.getPassword(), u.getPassword())`.
   - Calls `jwtUtil.generateToken(u.getEmail(), u.getRole())`.
3. [`JwtUtil.generateToken`](auth-service/src/main/java/com/ashu/authservice/Utill/JwtUtil.java#L29-L38) (commit `bbad1a9`) builds and signs the JWT:
   - `subject`: `email` (`sub` claim)
   - `claim("role", role)`: user's role (e.g., `"ADMIN"`)
   - `issuedAt`: current `Date` (`iat`)
   - `expiration`: current time + `1000 * 60 * 60 * 10` ms (**10 hours**, `exp`)
   - `signWith(secretKey)`: signs with HMAC-SHA (`HS256`) and calls `.compact()`.
4. Returns `200 OK` with `LoginResponseDTO(token)`, or `401 Unauthorized` if user lookup or password check fails.

### 4. Token Validation Flow (`GET /validate`)
1. [`AuthController.validateToken`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java#L38-L49) (commit `db99215`) reads `@RequestHeader("Authorization") String authHeader`.
2. Checks `authHeader == null || !authHeader.startsWith("Bearer ")` → returns `401 Unauthorized`.
3. Extracts the raw token via `authHeader.substring(7)` and passes it to [`AuthService.validateToken`](auth-service/src/main/java/com/ashu/authservice/Service/AuthService.java#L41-L49) (commit `fada09e`).
4. [`JwtUtil.validateToken`](auth-service/src/main/java/com/ashu/authservice/Utill/JwtUtil.java#L40-L52) (commit `23dc404`) runs:
   ```java
   Jwts.parser().verifyWith((SecretKey) secretKey)
           .build()
           .parseSignedClaims(substring);
   ```
   - Catches `SignatureException` → throws `JwtException("Invalid JWT signature")`.
   - Catches `JwtException` (including expired or malformed tokens) → throws `JwtException("Invalid JWT token")`.
5. `AuthService.validateToken` returns `true` or catches `JwtException` and returns `false`; `AuthController` maps this to `200 OK` or `401 Unauthorized`.

---

## 9. Endpoint Testing with REST Assured

The [`integration-tests`](integration-tests) module is a standalone Maven test project targeting the live `api-gateway` at `http://localhost:4004/`.

### [`AuthIntegrationTest.java`](integration-tests/src/test/java/AuthIntegrationTest.java) (commit `db18e1e`)
- `@BeforeAll` sets `RestAssured.baseURI = "http://localhost:4004/";`.
- **`shouldReturnOkWithValidToken()`**:
  - Sends `POST /auth/login` with JSON body `{"email": "testuser@test.com", "password": "password123"}` (`Content-Type: application/json`).
  - Asserts `statusCode(200)` and `body("token", notNullValue())`, extracts the `Response`, and prints `response.jsonPath().getString("token")`.
  - **Observed Surefire Report** ([`AuthIntegrationTest.txt`](integration-tests/target/surefire-reports/AuthIntegrationTest.txt) & [`TEST-AuthIntegrationTest.xml`](integration-tests/target/surefire-reports/TEST-AuthIntegrationTest.xml), committed in `b25134b`): `Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 1.517 s`, printing a signed HS256 JWT (`sub: "testuser@test.com"`, `role: "ADMIN"`, `exp - iat = 36000 s`).
- **`shouldReturnUnauthorizedOnInValidToken()`**:
  - Sends `POST /auth/login` with invalid credentials (`invalid@test.com` / `invalid23`) and asserts `statusCode(401)`.

### [`PatientIntegrationTest.java`](integration-tests/src/test/java/PatientIntegrationTest.java) (commit `390d430`)
- `@BeforeAll` sets `RestAssured.baseURI = "http://localhost:4004/";`.
- **`shouldReturnPatientsWithToken()`**:
  1. Authenticates via `POST /auth/login` with `testuser@test.com` / `password123`, asserts `200`, and extracts `.jsonPath().get("token")`.
  2. Issues `GET /api/patients/findAll` with `.header("Authorization", "Bearer " + token)` and asserts `statusCode(200)` and `.body("patients", notNullValue())`.
  - *(Code Note: [`PatientController.getAllPatients()`](patient-service/src/main/java/com/ashu/patientservice/Controller/PatientController.java#L27-L31) returns `ResponseEntity<List<PatientDTO>>` directly as a JSON array rather than an object with a `"patients"` wrapper property, and no Surefire report for `PatientIntegrationTest` is present in `integration-tests/target/surefire-reports`.)*

---

## 10. Detailed Reference of Every Service & Container

### 1. `patient-service`
- **Container**: `patient-service` (`ashutoshdocker91/patient-service:latest`) | **Port**: `4000` (internal only in Compose)
- **Depends On**: `patient-service-db` (`service_healthy`), `billing-service` (`service_started`), `kafka` (`service_started`)
- **Environment Overrides in `docker-compose.yaml`**:
  - `SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:9092`
  - `BILLING_SERVICE_ADDRESS=billing-service`, `BILLING_SERVICE_GRPC_PORT=9001`
  - `SPRING_DATASOURCE_URL=jdbc:postgresql://patient-service-db:5432/db`, `SPRING_DATASOURCE_USERNAME=ashu`, `SPRING_DATASOURCE_PASSWORD=ashu`
  - `SPRING_JPA_HIBERNATE_DDL_AUTO=update`, `SPRING_JPA_SHOW_SQL="true"`, `SPRING_SQL_INIT_MODE=always`
- **Domain & Persistence**:
  - [`Patient.java`](patient-service/src/main/java/com/ashu/patientservice/Model/Patient.java): `id` (`UUID`, `GenerationType.AUTO`—changed from `IDENTITY` in `648ab86` to avoid UUID conflict), `name`, `email` (`@Email`, `@Column(unique = true)`), `address`, `dateOfBirth` (`LocalDate`, updated in `09b3a0f`), `registered_Date` (`LocalDateTime`, `@CreationTimestamp`).
  - [`PatientRepository.java`](patient-service/src/main/java/com/ashu/patientservice/Repository/PatientRepository.java): `JpaRepository<Patient, UUID>` + `existsByEmail(String)` + `existsByEmailAndIdNot(String, UUID)` (added in `da7fa94` so updates don't conflict with the patient's own existing email).
  - [`data.sql`](patient-service/src/main/resources/data.sql): Creates `patient` table if missing and idempotently seeds **15 patients** (`John Doe` through `Isabella Walker`) using `WHERE NOT EXISTS`.
- **DTOs & Mapping**:
  - [`PatientRequestDTO.java`](patient-service/src/main/java/com/ashu/patientservice/Controller/PatientRequestDTO.java): `name` (`@NotBlank`, `@Size(max = 100)`), `email` (`@NotBlank`, `@Email`), `address` (`@NotBlank`), `dateOfBirth` (`@NotBlank`, parsed with `LocalDate.parse`).
  - [`PatientDTO.java`](patient-service/src/main/java/com/ashu/patientservice/DTO/PatientDTO.java): Exposes `id`, `name`, `email`, `dateOfBirth`, `address` (omitting `registered_Date`).
  - [`PatientMapper.java`](patient-service/src/main/java/com/ashu/patientservice/mapper/PatientMapper.java): Static `toPatientDTO`, `toPatient`, and `updatingPatient` helpers.
- **API Endpoints** (`/patients`, or `/api/patients` via gateway):
  - `GET /patients/findAll` → `200 OK` (`List<PatientDTO>`)
  - `POST /patients/add` → `202 Accepted` (`PatientDTO`) — validates unique email, saves to DB, triggers gRPC `CreateBillingAccount`, emits Kafka `Patient_Created`
  - `PUT /patients/{id}/update` → `202 Accepted` (`PatientDTO`) — checks ID existence and `existsByEmailAndIdNot`
  - `DELETE /patients/{id}/delete` → `200 OK` (`"Deleted"`)
- **Exception Handling** ([`GlobalExceptionHandler.java`](patient-service/src/main/java/com/ashu/patientservice/Exception/GlobalExceptionHandler.java)):
  - `MethodArgumentNotValidException` → `400 Bad Request` with `{field: defaultMessage}` map (refined to `getFieldErrors()` in `8ccb643`)
  - `EmailAlreadyExitsException` → `400 Bad Request` (`{"message": "Email already exists"}`)
  - `PatientNotFoundException` → `400 Bad Request` (`{"message": "Patient doesn't exists"}`)

### 2. `billing-service`
- **Container**: `billing-service` (`ashutoshdocker91/billing-service:latest`) | **Ports**: `4001:4001` (HTTP), `9001:9001` (gRPC)
- **Depends On**: `kafka` (`service_started`)
- **Implementation**:
  - [`BillingGrpcService.java`](billing-service/src/main/java/com/ashu/billingservice/grpc/BillingGrpcService.java): `@GrpcService` implementation of `BillingServiceGrpc.BillingServiceImplBase` exposing `createBillingAccount(BillingRequest, StreamObserver<BillingResponse>)` returning `accountId = "1234"` and `status = "ACTIVE"`.
  - [`billing_service.proto`](billing-service/src/main/proto/billing_service.proto): Defines `BillingService`, `BillingRequest`, and `BillingResponse`.

### 3. `analytics-service`
- **Container**: `analytics-service` (`ashutoshdocker91/analytics-service:latest`) | **Port**: `4002:4002`
- **Environment**: `SPRING_KAFKA_BOOTSTRAP_SERVERS : kafka:9092`
- **Implementation**:
  - [`KafkaConsumer.java`](analytics-service/src/main/java/com/ashu/analyticsservice/Kafka/KafkaConsumer.java): `@KafkaListener(topics="patient", groupId = "analytics-service")` consuming binary Protobuf messages and logging decoded fields.
  - [`patient_event.proto`](analytics-service/src/main/proto/patient_event.proto): Defines `patient.events.PatientEvent`.

### 4. `auth-service`
- **Container**: `auth-service` (`ashutoshdocker91/auth-service:latest`) | **Port**: `4005` (internal only in Compose)
- **Depends On**: `auth-service-db` (`service_healthy`)
- **Environment Overrides in `docker-compose.yaml`**:
  - `JWT_SECRET=BpyYhUYFxHnEhK5I00y3TLDJz3qkhjFEpPdQ6pJsG6q`
  - `SPRING_DATASOURCE_URL=jdbc:postgresql://auth-service-db:5432/auth`, `SPRING_DATASOURCE_USERNAME=ashu`, `SPRING_DATASOURCE_PASSWORD=ashu`
  - `SPRING_JPA_HIBERNATE_DDL_AUTO=update`, `SPRING_JPA_SHOW_SQL="true"`, `SPRING_SQL_INIT_MODE=always`
- **Implementation**:
  - [`User.java`](auth-service/src/main/java/com/ashu/authservice/Model/User.java): `@Table(name = "users")` with `UUID id`, unique `@Email email`, `password`, `role`.
  - [`data.sql`](auth-service/src/main/resources/data.sql): Seeds `testuser@test.com` (`id = 223e4567-e89b-12d3-a456-426614174006`, BCrypt hash for `password123`, role `ADMIN`).
  - Endpoints: `POST /login` (`AuthController.login`) and `GET /validate` (`AuthController.validateToken`).

### 5. `api-gateway`
- **Container**: `api-gateway` (`ashutoshdocker91/apigateway:latest`) | **Port**: `4004:4004`
- **Depends On**: `patient-service` (`service_started`), `auth-service` (`service_started`)
- **Environment**: `AUTH_SERVICE_URL=http://auth-service:4005`
- **Implementation**:
  - [`application.yml`](api-gateway/src/main/resources/application.yml): 4 gateway routes (`auth-service-route`, `patient-service-route`, `api-docs-patient-route`, `api-docs-auth-route`).
  - [`JwtValidationGatewayFilterFactory.java`](api-gateway/src/main/java/com/ashu/apigateway/filter/JwtValidationGatewayFilterFactory.java) & [`JwtValidationException.java`](api-gateway/src/main/java/com/ashu/apigateway/Exception/JwtValidationException.java).

### 6. Databases & Messaging Infrastructure (`docker-compose.yaml`)
- **`patient-service-db`**: `postgres:16`, DB `db`, credentials `ashu`/`ashu`, host port `5000:5432`, volume `patient-service-db`, healthcheck `pg_isready -U ashu -d db`.
- **`auth-service-db`**: `postgres:16`, DB `auth`, credentials `ashu`/`ashu`, host port `5001:5432`, volume `auth-service-db`, healthcheck `pg_isready -U ashu -d auth`.
- **`kafka` (`kafka-server`)**: `apache/kafka:latest` in KRaft mode, host ports `9092:9092` and `9094:9094`.

### 7. `integration-tests`
- Standalone test harness using REST Assured `6.3.0` + JUnit Jupiter `6.1.3` + Surefire `3.5.3` with [`AuthIntegrationTest.java`](integration-tests/src/test/java/AuthIntegrationTest.java) and [`PatientIntegrationTest.java`](integration-tests/src/test/java/PatientIntegrationTest.java).

---

## 11. Git & GitHub Development History

| Milestone / Tag | Commit Range | Dates | Key Commits & Changes Recorded in Git/GitHub |
| :--- | :--- | :--- | :--- |
| **Repo Bootstrap & `patient-service`** ([PR #1](https://github.com/Prince-decoder/Patient-Management-System/pull/1)) | `c1854cd` → `54f2697` | 2026-12-06 – 2026-12-09 | • `6a712f8`–`485b89e`: Bootstrapped `patient-service`, `Patient` entity, H2 console/DB on port `4000`, `648ab86` fixed UUID `GenerationType.AUTO` conflict.<br>• `3de3c6b`–`1683600`: Seed `data.sql`, DTOs, `PatientMapper`, `PatientService`, `PatientController` CRUD, `EmailAlreadyExitsException`, `PatientNotFoundException`.<br>• `da7fa94`–`c6546d1`: Added `existsByEmailAndIdNot`, field-level validation errors, `springdoc-openapi` + `@Tag`/`@Operation`.<br>• `416def6`–`3fa1b97`: Migrated H2 → PostgreSQL 16, added multi-stage `Dockerfile` and initial `docker-compose.yaml`. Merged via PR #1 (*"Patient Initial Service completed"*). |
| **`v1.0.1`** (`functional billing-service,patient-service and Analytics-service`) | `ea85124` → `fb3a962` | 2026-12-09 – 2026-12-12 | • `ea85124`–`1d89ae8`: Added `billing-service`, initially configured `net.devh` gRPC, then refactored to native Spring Boot `4.2.0` `spring-boot-starter-grpc-server` + `protobuf-maven-plugin`.<br>• `67b3861`–`b7b6af6`: Added `billing_service.proto`, `BillingGrpcService`, `BillingServiceGrpcClient`, wired gRPC call inside `PatientService.setPatient`, added `billing-service` to Compose.<br>• `0cfe13b`–`fb3a962`: Added `analytics-service`, `patient_event.proto`, `KafkaProducer`, `KafkaConsumer`, `protobuf-java` deserialization, and Kafka KRaft + `analytics-service` to Compose. |
| **`v1.0.2`** (`full functional till api-gateway`) | `4c29fd1` → `6e8594a` | 2026-12-12 – 2026-12-13 | • `4c29fd1`–`f61e5f2`: Added `api-gateway`, switched properties to `application.yml`, added `patient-service-route` & `api-docs-patient-route`, configured `<finalName>` and `Dockerfile`.<br>• `d2681ab`–`6e8594a`: Added `api-gateway` (`4004:4004`) to `docker-compose.yaml` and commented out direct host port `4000:4000` on `patient-service`. |
| **`v1.0.3`** (`fully functional auth service`) | `312a2ca` → `db99215` | 2026-12-13 – 2026-12-15 | • `312a2ca`–`18b4796`: Added `auth-service`, `SecurityConfig` (`BCryptPasswordEncoder`), `LoginRequestDTO`/`LoginResponseDTO`, `JwtUtil` (Base64 `JWT_SECRET`, HS256 signing), `User` entity, `UserRepository`, `UserService`, `AuthService.authenticate`, `AuthController.login`, and seeded `data.sql`.<br>• `43dd25f`–`db99215`: Configured PostgreSQL (`localhost:5001/auth`), added `Dockerfile`, and implemented `/validate` token verification across `JwtUtil`, `AuthService`, and `AuthController`. |
| **`v2.0.0`** (`Fully functional Patient management system`) & [PR #2](https://github.com/Prince-decoder/Patient-Management-System/pull/2) | `bcfb6fd` → `958f02b` | 2026-12-16 | • `bcfb6fd`–`692d0ba`: Added `JwtValidationGatewayFilterFactory`, `JwtValidationException`, `spring-boot-starter-webclient`, `/auth/**` + `/api-docs/auth` routes, `JwtValidation` filter on `patient-service-route`, and `auth-service` + `auth-service-db` in `docker-compose.yaml`.<br>• `023f775`–`ad0dded`: Added REST Assured `6.3.0` + JUnit Jupiter `6.1.3`, implemented `AuthIntegrationTest` & `PatientIntegrationTest`, recorded Surefire output, updated `.gitignore`, tagged `v2.0.0`, and merged `master` → `main` via PR #2 (*"Full functional patient service"*). |

---

## 12. Running & Verifying Locally

### Start Full Stack with Docker Compose
```bash
docker compose up --build -d
```

### Verify Authentication & Patient Workflows via Gateway (`:4004`)
```bash
# 1. Authenticate and capture JWT token
TOKEN=$(curl -s -X POST http://localhost:4004/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"testuser@test.com","password":"password123"}' | jq -r '.token')

# 2. Fetch seeded patients through JwtValidation filter
curl -s http://localhost:4004/api/patients/findAll \
  -H "Authorization: Bearer $TOKEN"

# 3. Create a patient (Postgres save -> gRPC billing account -> Kafka Patient_Created event)
curl -i -X POST http://localhost:4004/api/patients/add \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{
    "name": "Alice Tester",
    "email": "alice.tester@example.com",
    "address": "42 Spring Ave",
    "dateOfBirth": "1994-07-19"
  }'

# 4. Inspect analytics-service logs to verify Kafka consumption
docker logs analytics-service
```

### Access OpenAPI JSON via Gateway
- Patient Service: `http://localhost:4004/api-docs/patients`
- Auth Service: `http://localhost:4004/api-docs/auth`

### Run REST Assured Integration Tests
```bash
cd integration-tests
mvn test -Dtest=AuthIntegrationTest   # or `mvn test`
```
