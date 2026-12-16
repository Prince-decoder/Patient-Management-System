# Patient Management System

A containerized, event-driven microservices architecture for managing patients, billing accounts, authentication, and analytics, built with **Java 25**, **Spring Boot 4.2.0**, **Spring Cloud Gateway**, **gRPC**, **Apache Kafka**, **Protocol Buffers**, and **PostgreSQL 16**.

This documentation is grounded in the codebase, Docker configuration, Git commit history (`c1854cd` → `ad0dded`), release tags (`v1.0.1` → `v2.0.0`), and GitHub pull requests ([PR #1](https://github.com/Prince-decoder/Patient-Management-System/pull/1), [PR #2](https://github.com/Prince-decoder/Patient-Management-System/pull/2)).

---

## Table of Contents

1. [System Architecture](#system-architecture)
2. [Tools & Technology Stack](#tools--technology-stack)
3. [Service-by-Service Dependencies & Why They Are Used](#service-by-service-dependencies--why-they-are-used)
4. [Spring OpenAPI / Swagger Documentation](#spring-openapi--swagger-documentation)
5. [Inter-Service Communication Patterns](#inter-service-communication-patterns)
6. [Apache Kafka Producer & Consumer Implementation](#apache-kafka-producer--consumer-implementation)
7. [API Gateway](#api-gateway)
8. [JWT Authentication (Generation & Validation)](#jwt-authentication-generation--validation)
9. [Integration Testing with REST Assured](#integration-testing-with-rest-assured)
10. [Detailed Service Breakdown](#detailed-service-breakdown)
11. [Git & GitHub Evolution Timeline](#git--github-evolution-timeline)
12. [Running the System](#running-the-system)

---

## System Architecture

```mermaid
flowchart LR
    Client["Client / REST Assured Tests"] -->|HTTP :4004| GW["api-gateway (:4004)"]
    GW -->|"POST /auth/** (StripPrefix=1)"| Auth["auth-service (:4005)"]
    GW -->|"GET /validate (WebClient)"| Auth
    GW -->|"JWT Filter + /api/patients/** (StripPrefix=1)"| Patient["patient-service (:4000)"]
    Auth -->|JDBC :5432| AuthDB[("auth-service-db (Postgres 16)")]
    Patient -->|JDBC :5432| PatientDB[("patient-service-db (Postgres 16)")]
    Patient -->|"Synchronous gRPC :9001"| Billing["billing-service (HTTP :4001 / gRPC :9001)"]
    Patient -->|"Async Protobuf byte[] (topic: patient)"| Kafka["Apache Kafka KRaft (:9092 / :9094)"]
    Kafka -->|"@KafkaListener (group: analytics-service)"| Analytics["analytics-service (:4002)"]
```

All services run inside a shared Docker bridge network named `internal`. In `docker-compose.yaml`, `patient-service` (`4000`) and `auth-service` (`4005`) have their host port bindings commented out so external traffic enters through `api-gateway` (`4004`).

---

## Tools & Technology Stack

| Category | Tool / Technology | Version / Image | Role in Project |
| :--- | :--- | :--- | :--- |
| **Language & Runtime** | Java / OpenJDK | Java 25 (build), `openjdk:28-ea-trixie` (runtime) | Core application runtime across all modules |
| **Build Tool** | Apache Maven & Maven Wrapper | `mvnw`, `maven:4.0.0-rc-7-eclipse-temurin-25-noble` | Dependency management, Protobuf codegen, JAR packaging |
| **Application Framework** | Spring Boot | `4.2.0` | Microservice foundation (WebMVC, JPA, Security, Kafka, gRPC) |
| **API Gateway** | Spring Cloud Gateway (WebFlux) | `2026.0.0` | Reactive reverse proxy, routing, path rewriting, JWT filter |
| **Databases** | PostgreSQL & H2 | `postgres:16`, H2 (in-memory for early local dev) | Persistent per-service storage for `patient-service` and `auth-service` |
| **Synchronous RPC** | gRPC + Protocol Buffers | `spring-boot-starter-grpc-*`, `protobuf-maven-plugin` | Low-latency typed RPC between `patient-service` and `billing-service` |
| **Event Streaming** | Apache Kafka (KRaft mode) | `apache/kafka:latest` | Brokerless-Zookeeper event streaming on topic `patient` |
| **Serialization** | Protocol Buffers (`proto3`) | `com.google.protobuf:protobuf-java:4.36.2` | Compact binary schema for gRPC and Kafka `PatientEvent` payloads |
| **Security & Auth** | Spring Security + JJWT | `io.jsonwebtoken:jjwt-*` `0.13.0`, BCrypt | Password hashing, HMAC-SHA JWT creation and signature verification |
| **API Documentation** | Springdoc OpenAPI UI | `springdoc-openapi-starter-webmvc-ui:3.2.1` | Auto-generated OpenAPI 3 (`/v3/api-docs`) and Swagger UI |
| **Boilerplate Reduction** | Project Lombok | Managed by Spring Boot BOM | `@Data`, `@Slf4j`, `@AllArgsConstructor`, `@NoArgsConstructor` |
| **Integration Testing** | REST Assured + JUnit 5 + Surefire | `rest-assured:6.3.0`, `junit-jupiter:6.1.3`, `3.5.3` | End-to-end HTTP API tests through the API Gateway |
| **Containerization** | Docker & Docker Compose | Multi-stage Dockerfiles, Compose v2 | Reproducible builds (`ashutoshdocker91/*`) and multi-container orchestration |
| **VCS & Collaboration** | Git & GitHub | `Prince-decoder/Patient-Management-System` | Incremental feature commits, PR merges (`#1`, `#2`), release tags |

---

## Service-by-Service Dependencies & Why They Are Used

### 1. `patient-service` ([pom.xml](patient-service/pom.xml))
- **`spring-boot-starter-webmvc`**: Exposes REST endpoints under `/patients` for CRUD operations.
- **`spring-boot-starter-data-jpa`**: Object-relational mapping (`Patient` entity) and repository queries (`existsByEmail`, `existsByEmailAndIdNot`).
- **`spring-boot-starter-validation`**: Enforces Jakarta Bean Validation (`@NotBlank`, `@Email`, `@Size`) on `PatientRequestDTO`.
- **`postgresql` (`runtime`)**: Production JDBC driver (switched from H2 in commit `55f1bc4`).
- **`h2` & `spring-boot-h2console`**: Initially added in commit `37707a3` for rapid in-memory local testing before migrating to PostgreSQL.
- **`spring-boot-devtools`**: Hot reload during local development.
- **`lombok`**: Reduces boilerplate getters/setters/constructors and provides `@Slf4j` logging.
- **`springdoc-openapi-starter-webmvc-ui` (`3.2.1`)**: Generates OpenAPI 3 specs and Swagger UI (commit `7969c5a`).
- **`spring-boot-starter-grpc-client` & `spring-boot-starter-grpc-server`**: Enables gRPC support; the client starter provides Netty/gRPC runtime classes used by `BillingServiceGrpcClient` (commit `d56e388`).
- **`org.apache.tomcat:annotations-api` (`6.0.53`, `provided`)**: Required for `@Generated` annotations emitted by gRPC/Protobuf code generation.
- **`spring-boot-starter-kafka`**: Provides `KafkaTemplate` for publishing binary `PatientEvent` messages (commit `293fc3c`).
- **`protobuf-maven-plugin` (`io.github.ascopes`)**: Compiles `billing_service.proto` and `patient_event.proto` into Java classes during `mvn compile`.

### 2. `billing-service` ([pom.xml](billing-service/pom.xml))
- **`spring-boot-starter-webmvc`**: Provides HTTP server infrastructure on port `4001`.
- **`springdoc-openapi-starter-webmvc-ui` (`3.2.1`)**: Enables OpenAPI documentation support on the HTTP port.
- **`spring-boot-starter-grpc-server`**: Native Spring Boot 4.2.0 gRPC server starter that exposes `@GrpcService` beans on port `9001` (commits `f05c34c`, `1d89ae8`).
- **`org.apache.tomcat:annotations-api` (`6.0.53`, `provided`)**: Supports generated gRPC stub annotations.
- **`postgresql` (`runtime`)** & **`lombok`**: Present for database connectivity and `@Slf4j` logging.
- **`protobuf-maven-plugin`**: Generates `BillingServiceGrpc` and `BillingRequest`/`BillingResponse` classes from `billing_service.proto`.

### 3. `analytics-service` ([pom.xml](analytics-service/pom.xml))
- **`spring-boot-starter-kafka`**: Provides `@KafkaListener` and consumer container infrastructure to read from Kafka topic `patient` (commit `0cfe13b`).
- **`com.google.protobuf:protobuf-java` (`4.36.2`)**: Deserializes incoming `byte[]` payloads back into `PatientEvent` objects via `PatientEvent.parseFrom(event)` (commit `5221440`).
- **`spring-boot-starter-webmvc`**: Runs the service web context on port `4002`.
- **`lombok`**: Provides `@Slf4j` for logging consumed patient events.
- **`protobuf-maven-plugin`**: Compiles `patient_event.proto` into `patient.events.PatientEvent`.

### 4. `auth-service` ([pom.xml](auth-service/pom.xml))
- **`spring-boot-starter-security`**: Configures `SecurityFilterChain` and provides `BCryptPasswordEncoder` for password verification (commit `ad573e1`).
- **`io.jsonwebtoken:jjwt-api`, `jjwt-impl`, `jjwt-jackson` (`0.13.0`)**: Generates, signs, and parses HMAC-SHA JWT tokens (`JwtUtil`).
- **`spring-boot-starter-data-jpa`**, **`postgresql`**, **`h2`**, **`spring-boot-h2console`**: Persists and queries `User` entities in the `users` table (`auth` database).
- **`spring-boot-starter-webmvc`**: Exposes `/login` and `/validate` REST endpoints on port `4005`.
- **`springdoc-openapi-starter-webmvc-ui` (`3.2.1`)**: Exposes `/v3/api-docs` for authentication endpoints.
- **`lombok`**: Reduces boilerplate in `User`, `LoginRequestDTO`, and `LoginResponseDTO`.

### 5. `api-gateway` ([pom.xml](api-gateway/pom.xml))
- **`spring-cloud-starter-gateway-server-webflux`** (Spring Cloud `2026.0.0`): Non-blocking reactive API gateway for routing, `StripPrefix`, `RewritePath`, and custom `GatewayFilterFactory` execution (commit `4c29fd1`).
- **`spring-boot-starter-webclient`**: Provides reactive `WebClient` inside `JwtValidationGatewayFilterFactory` to call `auth-service` `/validate` asynchronously (commit `1d77384`).
- **`reactor-test` & `spring-boot-starter-test` (`test`)**: Reactive testing support.

### 6. `integration-tests` ([pom.xml](integration-tests/pom.xml))
- **`io.rest-assured:rest-assured` (`6.3.0`, managed via `rest-assured-bom`)**: Fluent HTTP client/assertion DSL for testing API Gateway routes end-to-end (commit `023f775`).
- **`org.junit.jupiter:junit-jupiter` (`6.1.3`)**: JUnit 5/6 test runner annotations (`@BeforeAll`, `@Test`).
- **`maven-surefire-plugin` (`3.5.3`)**: Executes integration tests and generates XML/text test reports.

---

## Spring OpenAPI / Swagger Documentation

OpenAPI documentation is enabled via `springdoc-openapi-starter-webmvc-ui` (`3.2.1`) in `patient-service`, `auth-service`, and `billing-service`.

- **Controller Annotations**:
  - [`PatientController.java`](patient-service/src/main/java/com/ashu/patientservice/Controller/PatientController.java) is annotated with `@Tag(name = "Patient", description = "API for managing Patients")` and each endpoint carries `@Operation(summary = ...)`:
    - `GET /patients/findAll` — `"get all patients"`
    - `POST /patients/add` — `"adding patient"`
    - `PUT /patients/{id}/update` — `"updating the patient details"`
    - `DELETE /patients/{id}/delete` — `"deleting patients"`
  - [`AuthController.java`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java) documents its endpoints with `@Operation`:
    - `POST /login` — `"for generation of tokken"`
    - `GET /validate` — `"Validate token"`

- **Exposing API Docs Through the API Gateway**:
  In [`api-gateway/src/main/resources/application.yml`](api-gateway/src/main/resources/application.yml) (commits `17f7361` and `9ef36f4`), `RewritePath` filters map gateway URLs directly to each service's `/v3/api-docs` JSON specification without requiring a JWT token:
  - `GET http://localhost:4004/api-docs/patients` → rewrites to `http://patient-service:4000/v3/api-docs`
  - `GET http://localhost:4004/api-docs/auth` → rewrites to `http://auth-service:4005/v3/api-docs`

---

## Inter-Service Communication Patterns

This project implements **three distinct inter-service communication mechanisms** depending on whether the interaction is low-latency synchronous RPC, decoupled asynchronous event streaming, or reactive HTTP gateway verification:

### 1. Synchronous gRPC + Protocol Buffers (`patient-service` → `billing-service`)
Used when creating a patient requires immediately creating a corresponding billing account before returning the response.

1. **Proto Contract** ([`billing_service.proto`](billing-service/src/main/proto/billing_service.proto), mirrored in [`patient-service`](patient-service/src/main/proto/billing_service.proto) in commit `7676361`):
   ```proto
   syntax = "proto3";
   option java_multiple_files = true;
   option java_package = "billing";

   service BillingService {
     rpc CreateBillingAccount (BillingRequest) returns (BillingResponse);
   }

   message BillingRequest {
     string patientId = 1;
     string name = 2;
     string email = 3;
   }

   message BillingResponse {
     string accountId = 1;
     string status = 2;
   }
   ```
2. **gRPC Server** ([`BillingGrpcService.java`](billing-service/src/main/java/com/ashu/billingservice/grpc/BillingGrpcService.java)):
   - Annotated with `@GrpcService` (`org.springframework.grpc.server.service.GrpcService`), extending `BillingServiceGrpc.BillingServiceImplBase`.
   - Listens on port `9001` (`spring.grpc.server.port=9001`).
   - Overrides `createBillingAccount(...)`, logs the incoming `BillingRequest`, builds `BillingResponse` (`accountId = "1234"`, `status = "ACTIVE"`), and sends it via `responseObserver.onNext(response)` + `responseObserver.onCompleted()`.
3. **gRPC Client** ([`BillingServiceGrpcClient.java`](patient-service/src/main/java/com/ashu/patientservice/grpc/BillingServiceGrpcClient.java)):
   - Reads `${billing.service.address:localhost}` and `${billing.service.grpc.port:9001}` (overridden in Docker Compose via `BILLING_SERVICE_ADDRESS=billing-service` and `BILLING_SERVICE_GRPC_PORT=9001`).
   - Initializes a `ManagedChannel` with `.usePlaintext().build()` and creates a `BillingServiceGrpc.BillingServiceBlockingStub`.
   - Called synchronously inside `PatientService.setPatient(...)` immediately after saving the `Patient` to PostgreSQL.

### 2. Asynchronous Event Streaming via Apache Kafka (`patient-service` → `analytics-service`)
Used to broadcast `Patient_Created` domain events without coupling `patient-service` to downstream analytics consumers. Details are in the [Kafka section](#apache-kafka-producer--consumer-implementation) below.

### 3. Reactive HTTP via `WebClient` (`api-gateway` → `auth-service`)
Used on every protected API Gateway request: [`JwtValidationGatewayFilterFactory`](api-gateway/src/main/java/com/ashu/apigateway/filter/JwtValidationGatewayFilterFactory.java) injects `WebClient.Builder` configured with `${auth.service.url}` (`AUTH_SERVICE_URL=http://auth-service:4005`) and performs a non-blocking `GET /validate` call with the client's `Authorization` header before routing to `patient-service`.

---

## Apache Kafka Producer & Consumer Implementation

### Broker Configuration ([`docker-compose.yaml`](docker-compose.yaml))
Kafka runs using `apache/kafka:latest` in **KRaft mode** (`KAFKA_PROCESS_ROLES: broker,controller`, `KAFKA_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093`), eliminating the need for Zookeeper:
- **Internal Docker listener**: `PLAINTEXT://kafka:9092` (used by `patient-service` and `analytics-service` inside the `internal` network).
- **External host listener**: `EXTERNAL://localhost:9094` (configured in `patient-service/src/main/resources/application.properties` for local runs).

### Shared Protobuf Event Schema
Both [`patient-service`](patient-service/src/main/proto/patient_event.proto) and [`analytics-service`](analytics-service/src/main/proto/patient_event.proto) define `patient_event.proto`:
```proto
syntax = "proto3";
package patient.events;
option java_multiple_files = true;

message PatientEvent {
  string patientId = 1;
  string name = 2;
  string email = 3;
  string event_type = 4;
}
```

### Producer (`patient-service`)
- **Configuration** (`application.properties` / `docker-compose.yaml`):
  - `spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer`
  - `spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.ByteArraySerializer`
  - `SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092` (in Docker Compose)
- **Implementation** ([`KafkaProducer.java`](patient-service/src/main/java/com/ashu/patientservice/kafka/KafkaProducer.java)):
  - Constructor-injects `KafkaTemplate<String, byte[]>`.
  - `sendEvent(Patient patient)` builds a `PatientEvent` (`patientId`, `name`, `email`, `eventType = "Patient_Created"`) and sends `event.toByteArray()` to topic `"patient"`.
  - Triggered in `PatientService.setPatient(...)` after persisting the patient and creating the gRPC billing account (commit `657c3a9`).

### Consumer (`analytics-service`)
- **Configuration** (`application.properties` / `docker-compose.yaml`):
  - `spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer`
  - `spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer`
  - `SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092` (in Docker Compose)
- **Implementation** ([`KafkaConsumer.java`](analytics-service/src/main/java/com/ashu/analyticsservice/Kafka/KafkaConsumer.java)):
  - Uses `@KafkaListener(topics = "patient", groupId = "analytics-service")`.
  - Parses incoming `byte[]` payloads via `PatientEvent.parseFrom(event)` and logs `PatientId`, `PatientName`, `PatientEmail`, and `EventType` (handling `InvalidProtocolBufferException`).

---

## API Gateway

`api-gateway` runs on port **`4004`** using `spring-cloud-starter-gateway-server-webflux`.

### Route Configuration ([`application.yml`](api-gateway/src/main/resources/application.yml))

| Route ID | Incoming Path Predicate | Target Service URI | Filters Applied | Auth Required |
| :--- | :--- | :--- | :--- | :--- |
| `auth-service-route` | `/auth/**` | `http://auth-service:4005` | `StripPrefix=1` | No (issues/validates tokens) |
| `patient-service-route` | `/api/patients/**` | `http://patient-service:4000` | `StripPrefix=1`, `JwtValidation` | Yes (`Bearer <token>`) |
| `api-docs-patient-route` | `/api-docs/patients` | `http://patient-service:4000` | `RewritePath=/api-docs/patients,/v3/api-docs` | No |
| `api-docs-auth-route` | `/api-docs/auth` | `http://auth-service:4005` | `RewritePath= /api-docs/auth,/v3/api-docs` | No |

### Custom JWT Filter & Error Handling
- **[`JwtValidationGatewayFilterFactory.java`](api-gateway/src/main/java/com/ashu/apigateway/filter/JwtValidationGatewayFilterFactory.java)** (commit `bcfb6fd`):
  1. Reads the `Authorization` header from `exchange.getRequest().getHeaders()`.
  2. If `token == null` or does not start with `"Bearer "`, immediately responds with `401 Unauthorized` and completes the exchange.
  3. Otherwise, calls `auth-service` (`GET /validate`) via `WebClient`, passing the `Authorization` header, and chains `.then(chain.filter(exchange))` upon `200 OK`.
- **[`JwtValidationException.java`](api-gateway/src/main/java/com/ashu/apigateway/Exception/JwtValidationException.java)** (commit `67ca230`):
  - `@RestControllerAdvice` handler for `WebClientResponseException.Unauthorized`, ensuring invalid/expired tokens from `auth-service` return HTTP `401 Unauthorized` instead of a 500 error.

---

## JWT Authentication (Generation & Validation)

Authentication is handled by `auth-service` (`4005`) using **JJWT `0.13.0`**, **Spring Security**, and **BCrypt**.

### Security & Secret Key Setup
- **[`SecurityConfig.java`](auth-service/src/main/java/com/ashu/authservice/Config/SecurityConfig.java)**:
  - Disables CSRF and permits incoming requests at the Spring Security filter chain level (so `/login` and `/validate` are reachable from the gateway), while registering `BCryptPasswordEncoder` as the `PasswordEncoder` bean.
- **[`JwtUtil.java`](auth-service/src/main/java/com/ashu/authservice/Utill/JwtUtil.java)**:
  - Injects `${jwt.secret}` (supplied via `JWT_SECRET` in `docker-compose.yaml`).
  - Base64-decodes the secret into bytes and creates an HMAC-SHA `SecretKey` using `Keys.hmacShaKeyFor(keyBytes)`.

### 1. Token Generation Flow (`POST /auth/login` → `POST /login`)
1. Client sends `LoginRequestDTO` (`email` with `@Email`/`@NotBlank`, `password` with `@NotBlank`/`@Size(min = 8)`).
2. `AuthController.login` delegates to `AuthService.authenticate(loginRequestDTO)`.
3. `UserService.findByEmail(email)` queries PostgreSQL (`users` table) via `UserRepository`.
4. `passwordEncoder.matches(rawPassword, user.getPassword())` verifies the BCrypt hash (pre-seeded admin user in [`auth-service/src/main/resources/data.sql`](auth-service/src/main/resources/data.sql): `testuser@test.com` / `password123`, role `ADMIN`).
5. On match, `JwtUtil.generateToken(email, role)` builds a compact JWT containing:
   - `subject`: user's email
   - `claim("role", role)`
   - `issuedAt`: current timestamp
   - `expiration`: 10 hours (`System.currentTimeMillis() + 1000 * 60 * 60 * 10`)
   - Signed with `secretKey` (`HS256`).
6. Returns `200 OK` with `LoginResponseDTO(token)`, or `401 Unauthorized` if credentials are invalid.

### 2. Token Validation Flow (`GET /validate`)
1. `api-gateway` (or a direct caller) sends `GET /validate` with `Authorization: Bearer <token>`.
2. `AuthController.validateToken` verifies the header starts with `"Bearer "` and passes `authHeader.substring(7)` to `AuthService.validateToken`.
3. `JwtUtil.validateToken` executes `Jwts.parser().verifyWith((SecretKey) secretKey).build().parseSignedClaims(token)`, throwing `JwtException` on invalid signature (`SignatureException`) or malformed/expired tokens.
4. `AuthController` returns `200 OK` when valid or `401 Unauthorized` when invalid.

---

## Integration Testing with REST Assured

The [`integration-tests`](integration-tests) module verifies live gateway + microservice behavior over HTTP against `http://localhost:4004/`.

- **Setup**: Uses `RestAssured.baseURI = "http://localhost:4004/"` inside JUnit 5 `@BeforeAll`.
- **[`AuthIntegrationTest.java`](integration-tests/src/test/java/AuthIntegrationTest.java)** (commit `db18e1e`):
  - `shouldReturnOkWithValidToken()`: Sends `POST /auth/login` with seeded credentials (`testuser@test.com` / `password123`), asserts `statusCode(200)` and `body("token", notNullValue())`, and prints the generated JWT.
    - *Recorded Surefire output* ([`AuthIntegrationTest.txt`](integration-tests/target/surefire-reports/AuthIntegrationTest.txt)): `Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 1.517 s`.
  - `shouldReturnUnauthorizedOnInValidToken()`: Sends `POST /auth/login` with invalid credentials (`invalid@test.com` / `invalid23`) and asserts `statusCode(401)`.
- **[`PatientIntegrationTest.java`](integration-tests/src/test/java/PatientIntegrationTest.java)** (commit `390d430`):
  - `shouldReturnPatientsWithToken()`: First authenticates via `POST /auth/login` to extract `token` from the JSON response, then sends `GET /api/patients/findAll` with header `Authorization: Bearer <token>`, asserting `statusCode(200)` and `body("patients", notNullValue())`. *(Note: `PatientController.getAllPatients()` returns a JSON array `List<PatientDTO>` directly rather than a wrapped `"patients"` object.)*

---

## Detailed Service Breakdown

### 1. `patient-service`
- **Port**: `4000` | **Database**: `patient-service-db` (`postgres:16`, DB `db`, host port `5000:5432`)
- **Domain Model** ([`Patient.java`](patient-service/src/main/java/com/ashu/patientservice/Model/Patient.java)):
  - `id` (`UUID`, `@GeneratedValue(strategy = GenerationType.AUTO)`)
  - `name` (`String`, `@NotNull`)
  - `email` (`String`, `@NotNull`, `@Email`, `@Column(unique = true)`)
  - `address` (`String`, `@NotNull`)
  - `dateOfBirth` (`LocalDate`, `@NotNull`)
  - `registered_Date` (`LocalDateTime`, `@CreationTimestamp`)
- **REST Endpoints** (`/patients` directly, or `/api/patients` via gateway):
  - `GET /patients/findAll` → `200 OK` returning `List<PatientDTO>`
  - `POST /patients/add` → `202 Accepted` returning created `PatientDTO` (checks duplicate email, saves patient, calls `BillingServiceGrpcClient.createBillingAccount`, publishes `PatientEvent` to Kafka)
  - `PUT /patients/{id}/update` → `202 Accepted` returning updated `PatientDTO` (checks patient existence and `existsByEmailAndIdNot`)
  - `DELETE /patients/{id}/delete` → `200 OK` (`"Deleted"`)
- **Exception Handling** ([`GlobalExceptionHandler.java`](patient-service/src/main/java/com/ashu/patientservice/Exception/GlobalExceptionHandler.java)):
  - Handles `MethodArgumentNotValidException` (field-level map), `EmailAlreadyExitsException`, and `PatientNotFoundException` with `400 Bad Request`.
- **Seed Data** ([`patient-service/src/main/resources/data.sql`](patient-service/src/main/resources/data.sql)): Pre-populates 15 patients idempotently (`WHERE NOT EXISTS`) with fixed UUIDs.

### 2. `billing-service`
- **Ports**: `4001` (HTTP), `9001` (gRPC)
- **Responsibilities**: Exposes `BillingGrpcService` (`CreateBillingAccount` RPC) over gRPC (`9001`). Accepts `BillingRequest` (`patientId`, `name`, `email`) and returns `BillingResponse` (`accountId`, `status`).
- **Docker**: Multi-stage build exposing `4001` and `9001`; depends on `kafka` in `docker-compose.yaml`.

### 3. `analytics-service`
- **Port**: `4002`
- **Responsibilities**: Consumes Protobuf-serialized `PatientEvent` messages from the `patient` Kafka topic under consumer group `analytics-service` and logs patient creation events (`PatientId`, `PatientName`, `PatientEmail`, `EventType`).

### 4. `auth-service`
- **Port**: `4005` | **Database**: `auth-service-db` (`postgres:16`, DB `auth`, host port `5001:5432`)
- **Domain Model** ([`User.java`](auth-service/src/main/java/com/ashu/authservice/Model/User.java)):
  - Mapped to `users` table with `id` (`UUID`), `email` (`unique`), `password` (BCrypt hash), `role` (`String`).
- **Endpoints** (`/` directly, or `/auth/**` via gateway):
  - `POST /login`: Authenticates user and issues a 10-hour signed JWT.
  - `GET /validate`: Validates a `Bearer` JWT signature and expiration.
- **Seed Data** ([`auth-service/src/main/resources/data.sql`](auth-service/src/main/resources/data.sql)): Inserts default admin `testuser@test.com` (`password123`, role `ADMIN`).

### 5. `api-gateway`
- **Port**: `4004`
- **Responsibilities**: Single public entry point routing `/auth/**` to `auth-service`, `/api/patients/**` (protected by `JwtValidationGatewayFilterFactory`) to `patient-service`, and `/api-docs/*` routes to downstream OpenAPI endpoints.

### 6. `integration-tests`
- **Responsibilities**: Standalone Maven test suite running REST Assured tests against the live gateway (`http://localhost:4004/`) to validate authentication and protected patient endpoints.

---

## Git & GitHub Evolution Timeline

The repository was developed incrementally across four tagged milestones and two GitHub Pull Requests:

| Milestone / Tag | Date | Summary from Git & GitHub Logs |
| :--- | :--- | :--- |
| **Initial Setup → PR #1** (`c1854cd` → `54f2697`) | 2026-12-06 – 2026-12-09 | Bootstrapped `patient-service` with H2, added `Patient` model, `data.sql`, DTOs, mapper, CRUD endpoints, custom exceptions, OpenAPI (`springdoc`), migrated to PostgreSQL 16, and added `Dockerfile` + `docker-compose.yaml`. Merged via [PR #1](https://github.com/Prince-decoder/Patient-Management-System/pull/1) (*"Patient Initial Service completed"*). |
| **`v1.0.1`** (`ea85124` → `fb3a962`) | 2026-12-09 – 2026-12-12 | Added `billing-service` with `billing_service.proto` & `BillingGrpcService`, wired `BillingServiceGrpcClient` in `patient-service`, added `analytics-service` + Apache Kafka (`KafkaProducer` / `KafkaConsumer` using `patient_event.proto`), and updated `docker-compose.yaml`. Tag: *`functional billing-service,patient-service and Analytics-service`*. |
| **`v1.0.2`** (`4c29fd1` → `6e8594a`) | 2026-12-12 – 2026-12-13 | Created `api-gateway` with Spring Cloud Gateway WebFlux, configured routes (`/api/patients/**`, `/api-docs/patients`), added `Dockerfile` and Compose integration. Tag: *`full functional till api-gateway`*. |
| **`v1.0.3`** (`312a2ca` → `db99215`) | 2026-12-13 – 2026-12-15 | Created `auth-service` with Spring Security (`BCryptPasswordEncoder`), `User` entity + `data.sql`, `JwtUtil` (HMAC-SHA key from `JWT_SECRET`), `/login` token generation, `/validate` token verification, PostgreSQL config, and `Dockerfile`. Tag: *`fully functional auth service`*. |
| **`v2.0.0` → PR #2** (`bcfb6fd` → `958f02b`) | 2026-12-16 | Added `JwtValidationGatewayFilterFactory` + `JwtValidationException` in `api-gateway`, routed `/auth/**` and `/api-docs/auth`, added `auth-service` + `auth-service-db` to `docker-compose.yaml`, and built `integration-tests` using REST Assured & JUnit 5. Tagged `v2.0.0` (*`Fully functional Patient management system`*) and merged into `main` via [PR #2](https://github.com/Prince-decoder/Patient-Management-System/pull/2) (*"Full functional patient service"*). |

---

## Running the System

### Prerequisites
- Docker & Docker Compose
- Java 25 & Maven (only needed if building/running outside Docker or running `integration-tests`)

### 1. Start All Services with Docker Compose
```bash
docker compose up --build -d
```

Exposed host ports:
- **API Gateway**: `http://localhost:4004`
- **Billing Service**: `http://localhost:4001` (HTTP), `localhost:9001` (gRPC)
- **Analytics Service**: `http://localhost:4002`
- **Kafka (External Listener)**: `localhost:9094`
- **Patient Postgres DB**: `localhost:5000` (`db`, user/pass: `ashu`/`ashu`)
- **Auth Postgres DB**: `localhost:5001` (`auth`, user/pass: `ashu`/`ashu`)

### 2. Example API Flow via Gateway (`:4004`)
1. **Obtain a JWT token**:
   ```bash
   curl -X POST http://localhost:4004/auth/login \
     -H "Content-Type: application/json" \
     -d '{"email":"testuser@test.com","password":"password123"}'
   ```
2. **Fetch patients through the protected route**:
   ```bash
   curl http://localhost:4004/api/patients/findAll \
     -H "Authorization: Bearer <YOUR_JWT_TOKEN>"
   ```
3. **Create a patient** (triggers PostgreSQL save → gRPC `CreateBillingAccount` → Kafka `Patient_Created` event):
   ```bash
   curl -X POST http://localhost:4004/api/patients/add \
     -H "Content-Type: application/json" \
     -H "Authorization: Bearer <YOUR_JWT_TOKEN>" \
     -d '{
       "name": "Test Patient",
       "email": "test.patient@example.com",
       "address": "100 Health Way",
       "dateOfBirth": "1992-05-10"
     }'
   ```

### 3. View OpenAPI Specs via Gateway
- Patient Service OpenAPI JSON: `http://localhost:4004/api-docs/patients`
- Auth Service OpenAPI JSON: `http://localhost:4004/api-docs/auth`

### 4. Run Integration Tests
With the Docker Compose stack running on `localhost:4004`:
```bash
cd integration-tests
mvn test
```
