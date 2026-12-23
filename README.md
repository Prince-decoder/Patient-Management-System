# Patient Management System

A containerized, event-driven microservices architecture for managing patients, billing accounts, authentication, and real-time analytics—built with **Java 25**, **Spring Boot 4.2.0**, **Spring Cloud Gateway (WebFlux)**, **gRPC + Protocol Buffers**, **Apache Kafka (KRaft / Amazon MSK)**, **JWT Authentication**, **PostgreSQL 16**, **Springdoc OpenAPI**, **REST Assured**, and **Infrastructure as Code (AWS CDK v2 & Terraform)**.

Every section below is verified directly against the source code, Maven POMs, Dockerfiles, Docker Compose configuration, Terraform & CDK templates, Git commit history (`c1854cd` → `b45c280`), release tags (`v1.0.1` → `v2.0.0`), and GitHub Pull Requests ([PR #1](https://github.com/Prince-decoder/Patient-Management-System/pull/1), [PR #2](https://github.com/Prince-decoder/Patient-Management-System/pull/2)).

---

## Table of Contents

1. [System Architecture & Request Flow](#1-system-architecture--request-flow)
2. [Tools, Runtimes & Infrastructure Stack](#2-tools-runtimes--infrastructure-stack)
3. [Service Dependencies & Why Each Is Used](#3-service-dependencies--why-each-is-used)
4. [Spring OpenAPI / Swagger Documentation](#4-spring-openapi--swagger-documentation)
5. [Inter-Service Communication Mechanisms](#5-inter-service-communication-mechanisms)
6. [Kafka Producer & Consumer Implementation](#6-kafka-producer--consumer-implementation)
7. [API Gateway Configuration, Routing & Filtering](#7-api-gateway-configuration-routing--filtering)
8. [JWT Token Generation, Validation & User Registration (`auth-service`)](#8-jwt-token-generation-validation--user-registration-auth-service)
9. [Integration Testing with REST Assured](#9-integration-testing-with-rest-assured)
10. [Detailed Reference of Every Service](#10-detailed-reference-of-every-service)
11. [Terraform AWS Infrastructure & Resource Allocation (`terraform/001/main.tf`)](#11-terraform-aws-infrastructure--resource-allocation-terraform001maintf)
12. [AWS CDK vs. Terraform Infrastructure Comparison](#12-aws-cdk-vs-terraform-infrastructure-comparison)
13. [Git & GitHub Evolution Timeline](#13-git--github-evolution-timeline)
14. [Running Locally & Deploying to AWS](#14-running-locally--deploying-to-aws)

---

## 1. System Architecture & Request Flow

### Logical Service Topology

Locally, containers run on an isolated Docker bridge network named `internal` ([`docker-compose.yaml`](docker-compose.yaml)), where `patient-service` (`4000`) and `auth-service` (`4005`) keep their host ports disabled so all external API traffic routes through `api-gateway` (`4004`). In AWS, the same topology runs in private VPC subnets on **ECS Fargate** behind an internet-facing **Application Load Balancer**, using **AWS Cloud Map** (`patient-management.local`) for internal DNS discovery.

```mermaid
flowchart LR
    Client["Client / REST Assured"] -->|"HTTP :4004 (Docker) / ALB :80 (AWS)"| GW["api-gateway (:4004)"]

    GW -->|"POST /auth/** (StripPrefix=1, unauthenticated)"| Auth["auth-service (:4005 internal)"]
    GW -->|"GET /validate (WebClient + Bearer JWT)"| Auth
    GW -->|"JwtValidation + /api/patients/** (StripPrefix=1)"| Patient["patient-service (:4000 internal)"]

    Auth -->|"JDBC :5432"| AuthDB[("auth-service-db<br/>Postgres 16 (Docker :5001 / RDS 16.11)")]
    Patient -->|"JDBC :5432"| PatientDB[("patient-service-db<br/>Postgres 16 (Docker :5000 / RDS 16.11)")]

    Patient -->|"Synchronous gRPC :9001<br/>BillingService.CreateBillingAccount"| Billing["billing-service<br/>HTTP :4001 | gRPC :9001"]
    Patient -->|"Async Protobuf byte[]<br/>Topic: patient"| Kafka["Kafka KRaft (:9092 / :9094)<br/>or Amazon MSK 4.2.x.kraft"]
    Kafka -->|"@KafkaListener<br/>groupId: analytics-service"| Analytics["analytics-service (:4002)"]
```

### End-to-End Request Lifecycle (`Register` / `Login` → `Create Patient`)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client / REST Assured
    participant G as api-gateway (:4004)
    participant A as auth-service (:4005)
    participant ADB as auth-service-db (:5432)
    participant P as patient-service (:4000)
    participant PDB as patient-service-db (:5432)
    participant B as billing-service (:9001)
    participant K as Kafka Broker (:9092)
    participant AN as analytics-service (:4002)

    C->>G: POST /auth/login {email, password}
    G->>A: POST /login (StripPrefix=1)
    A->>ADB: UserRepository.findByEmail(email)
    A->>A: BCryptPasswordEncoder.matches() & Jwts.builder() HS256 (10h TTL)
    A-->>C: 200 OK {token}

    C->>G: POST /api/patients/add + Authorization: Bearer <token>
    G->>A: WebClient GET /validate (Authorization header)
    A->>A: Jwts.parser().verifyWith(secretKey).parseSignedClaims(jwt)
    A-->>G: 200 OK
    G->>P: POST /patients/add (StripPrefix=1)
    P->>PDB: existsByEmail(email) + save(Patient) [UUID + @CreationTimestamp]
    P->>B: gRPC CreateBillingAccount(patientId, name, email)
    B-->>P: BillingResponse(accountId="1234", status="ACTIVE")
    P->>K: KafkaTemplate.send("patient", PatientEvent.toByteArray())
    P-->>C: 202 Accepted (PatientDTO)
    K-->>AN: @KafkaListener consumeEvent(byte[]) -> PatientEvent.parseFrom(...)
```

---

## 2. Tools, Runtimes & Infrastructure Stack

| Category | Tool / Technology | Exact Version / Image | Where Used | Purpose in the System |
| :--- | :--- | :--- | :--- | :--- |
| **Language** | Java | `25` (`<java.version>25</java.version>`, OpenJDK `25.0.5.1`) | All 7 Maven modules | Source/target compilation across microservices, tests, and CDK |
| **Build Tool** | Apache Maven & Wrapper | `./mvnw`, `maven:4.0.0-rc-7-eclipse-temurin-25-noble` | All modules & Docker builder stage | Dependency resolution, Protobuf code generation, JAR packaging |
| **Runtime Container** | OpenJDK | `openjdk:28-ea-trixie` | All 5 service `Dockerfile`s (`runner`) | Executes fat JAR via `ENTRYPOINT ["java","-jar","app.jar"]` |
| **Core Framework** | Spring Boot | `4.2.0` (`spring-boot-starter-parent`) | All 5 microservices | WebMVC, Data JPA, Validation, Security, Kafka, WebClient, native gRPC |
| **API Gateway** | Spring Cloud Gateway | `2026.0.0` (`spring-cloud-dependencies`) | `api-gateway` | Reactive WebFlux routing, `StripPrefix`/`RewritePath`, `AbstractGatewayFilterFactory` |
| **Databases** | PostgreSQL & H2 | `postgres:16` (Docker) / `16.11` (AWS RDS), H2 | `patient-service`, `auth-service` | Database-per-service persistence (migrated from H2 to Postgres in commit `55f1bc4`) |
| **Synchronous RPC** | gRPC + Protocol Buffers | `proto3`, `spring-boot-starter-grpc-*`, `protobuf-maven-plugin` | `patient-service`, `billing-service` | Low-latency HTTP/2 binary RPC (`CreateBillingAccount`) |
| **Event Streaming** | Apache Kafka & Amazon MSK | `apache/kafka:latest` (KRaft) / AWS MSK `4.2.x.kraft` | `patient-service`, `analytics-service` | Asynchronous event streaming on topic `patient` (`kafka-clients:4.4.0`, `spring-kafka:4.2.0`) |
| **Serialization** | Google Protocol Buffers | `com.google.protobuf:protobuf-java:4.36.2` | `patient-service`, `billing-service`, `analytics-service` | Compact binary payloads for gRPC messages and `PatientEvent` Kafka records |
| **Security & JWT** | Spring Security + JJWT | `io.jsonwebtoken:jjwt-{api,impl,jackson}:0.13.0`, BCrypt | `auth-service` | Password hashing, stateless HTTP config, HMAC-SHA JWT signing & verification |
| **API Documentation** | Springdoc OpenAPI UI | `springdoc-openapi-starter-webmvc-ui:3.2.1` | `patient-service`, `billing-service`, `auth-service` | Auto-generated OpenAPI 3 JSON (`/v3/api-docs`) and Swagger UI |
| **Boilerplate Removal** | Project Lombok | Managed by Spring Boot `4.2.0` | All 5 microservices | `@Data`, `@Slf4j`, `@AllArgsConstructor`, `@NoArgsConstructor` |
| **API Testing** | REST Assured + JUnit 5 + Surefire | `rest-assured:6.3.0`, `junit-jupiter:6.1.3`, `3.5.3` | `integration-tests` | End-to-end HTTP endpoint integration tests through `api-gateway` |
| **Containerization** | Docker & Docker Compose | Multi-stage Dockerfiles + `docker-compose.yaml` | Root & all 5 services | Reproducible builds (`ashutoshdocker91/*:latest`) and local multi-container stack |
| **IaC (AWS CDK)** | AWS CDK Java + CloudFormation | `aws-cdk-lib:2.279.0`, `constructs:[10.0.0,11.0.0)` | `Infrastructure/` & `localstack-deploy.sh` | Synthesizes CloudFormation templates (`cdk.out/local.template.json`) |
| **IaC (Terraform)** | Terraform + AWS Provider | Terraform `>= 1.5.0`, `hashicorp/aws:6.75.0` | `terraform/001/` | Declarative AWS provisioning (`main.tf`, `.terraform.lock.hcl`, `terraform.tfvars`) |
| **VCS & Hosting** | Git & GitHub | `Prince-decoder/Patient-Management-System` | Repository | Feature history, Pull Requests ([PR #1](https://github.com/Prince-decoder/Patient-Management-System/pull/1), [PR #2](https://github.com/Prince-decoder/Patient-Management-System/pull/2)), and tags |

### Multi-Stage Docker Build Pattern
Every microservice `Dockerfile` ([`patient-service`](patient-service/Dockerfile), [`billing-service`](billing-service/Dockerfile), [`analytics-service`](analytics-service/Dockerfile), [`auth-service`](auth-service/Dockerfile), [`api-gateway`](api-gateway/Dockerfile)) implements a two-stage build:
1. **Builder (`maven:4.0.0-rc-7-eclipse-temurin-25-noble`)**: Copies `pom.xml`, warms the local cache with `RUN mvn dependency:go-offline -B`, copies `src`, and runs `RUN mvn clean package -DskipTests`. Every service sets `<finalName>` in `pom.xml` so the artifact path is deterministic (`<service>.jar`).
2. **Runner (`openjdk:28-ea-trixie`)**: Copies only the compiled fat JAR into `app.jar`, exposes service ports, and runs `ENTRYPOINT ["java","-jar","app.jar"]`.

---

## 3. Service Dependencies & Why Each Is Used

### 1. `patient-service` ([`patient-service/pom.xml`](patient-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Exposes REST CRUD endpoints under `/patients` (`PatientController`) |
| Spring Data JPA | `org.springframework.boot:spring-boot-starter-data-jpa` | ORM mapping for `Patient` entity and derived queries (`existsByEmail`, `existsByEmailAndIdNot`) |
| Bean Validation | `org.springframework.boot:spring-boot-starter-validation` | Validates `PatientRequestDTO` constraints (`@NotBlank`, `@Email`, `@Size`) via `@Valid` |
| PostgreSQL Driver | `org.postgresql:postgresql` (`runtime`) | Production JDBC driver for `patient-service-db`; replaced H2 in commit `55f1bc4` |
| H2 & H2 Console | `com.h2database:h2`, `spring-boot-h2console` | Added in commit `37707a3` for early in-memory local testing before Postgres migration |
| DevTools | `org.springframework.boot:spring-boot-devtools` (`optional`) | Automatic restarts during local IDE development |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | Generates boilerplate getters/setters/constructors and `@Slf4j` loggers |
| OpenAPI UI | `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` | Generates OpenAPI 3 documentation (`/v3/api-docs`) and Swagger UI (commit `7969c5a`) |
| gRPC Client & Server | `spring-boot-starter-grpc-client`, `spring-boot-starter-grpc-server` | Supplies gRPC/Netty client channel and stub classes for `BillingServiceGrpcClient` (commit `d56e388`) |
| Annotations API | `org.apache.tomcat:annotations-api:6.0.53` (`provided`) | Required for `@Generated` annotations produced by Protobuf/gRPC code generation |
| Spring Kafka | `org.springframework.boot:spring-boot-starter-kafka` | Provides `KafkaTemplate<String, byte[]>` used by `KafkaProducer` (commit `293fc3c`) |
| Test Starters | `spring-boot-starter-{data-jpa,validation,webmvc}-test` (`test`) | Spring Boot test slice support |
| Protobuf Plugin | `io.github.ascopes:protobuf-maven-plugin` | Compiles `billing_service.proto` and `patient_event.proto` into Java classes during `mvn compile` |

### 2. `billing-service` ([`billing-service/pom.xml`](billing-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Runs Tomcat HTTP web context on port `4001` |
| OpenAPI UI | `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` | OpenAPI documentation support on port `4001` |
| Native gRPC Server | `org.springframework.boot:spring-boot-starter-grpc-server` | Native Spring Boot `4.2.0` starter that auto-registers `@GrpcService` (`BillingGrpcService`) on port `9001` |
| Annotations API | `org.apache.tomcat:annotations-api:6.0.53` (`provided`) | Supports `@Generated` annotations on generated gRPC server stubs |
| PostgreSQL Driver | `org.postgresql:postgresql` (`runtime`) | Pre-wired JDBC driver for future billing database persistence |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | `@Slf4j` logging in `BillingGrpcService` |
| WebMVC Test | `org.springframework.boot:spring-boot-starter-webmvc-test` (`test`) | Context smoke testing |
| Protobuf Plugin | `io.github.ascopes:protobuf-maven-plugin` | Generates `BillingServiceGrpc`, `BillingRequest`, and `BillingResponse` from `billing_service.proto` |

> **Git History Refactor (`f05c34c` → `1d89ae8`):** Initially (commit `f05c34c`), `billing-service` used third-party `net.devh:grpc-spring-boot-starter:3.1.0.RELEASE` with explicit `io.grpc:grpc-netty-shaded:1.86.0`, `grpc-protobuf:1.86.0`, `grpc-stub:1.86.0`, and `protobuf-java:4.36.2`. In commit `1d89ae8`, these were replaced by Spring Boot `4.2.0`'s BOM-managed `spring-boot-starter-grpc-server` and `io.github.ascopes:protobuf-maven-plugin` so proto code regenerates cleanly on every Maven compile.

### 3. `analytics-service` ([`analytics-service/pom.xml`](analytics-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Spring Kafka | `org.springframework.boot:spring-boot-starter-kafka` | Enables `@KafkaListener` consumer loop in `KafkaConsumer` (commit `0cfe13b`) |
| Protobuf Java | `com.google.protobuf:protobuf-java:4.36.2` | Provides `PatientEvent.parseFrom(byte[])` and `InvalidProtocolBufferException` (commit `5221440`) |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Hosts Spring Boot web application on port `4002` |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | `@Slf4j` logging in `KafkaConsumer` |
| Test Starters | `spring-boot-starter-{kafka,webmvc}-test` (`test`) | Application context and Kafka test slices |
| Protobuf Plugin | `io.github.ascopes:protobuf-maven-plugin` | Compiles `patient_event.proto` into `patient.events.PatientEvent` |

### 4. `auth-service` ([`auth-service/pom.xml`](auth-service/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Spring Security | `org.springframework.boot:spring-boot-starter-security` | Configures `SecurityFilterChain` and provides `BCryptPasswordEncoder` (commit `ad573e1`) |
| JJWT (`api`, `impl`, `jackson`) | `io.jsonwebtoken:jjwt-{api,impl,jackson}:0.13.0` | Builds, HMAC-signs, and parses JWT tokens in `JwtUtil` (`impl` & `jackson` are `runtime` scoped) |
| Spring Data JPA | `org.springframework.boot:spring-boot-starter-data-jpa` | Persists `User` entities (`users` table) and provides `UserRepository.findByEmail` |
| PostgreSQL Driver | `org.postgresql:postgresql` (`runtime`) | JDBC driver for `auth-service-db` (`auth` database) |
| H2 & H2 Console | `com.h2database:h2` (`runtime`), `spring-boot-h2console` | Optional local in-memory database and web console |
| Web MVC | `org.springframework.boot:spring-boot-starter-webmvc` | Exposes `POST /login`, `POST /register`, and `GET /validate` on port `4005` |
| OpenAPI UI | `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` | Generates `/v3/api-docs` and Swagger UI for authentication endpoints |
| Lombok | `org.projectlombok:lombok` (`optional` + `annotationProcessorPaths`) | `@Data`, `@NoArgsConstructor`, `@AllArgsConstructor` for models and DTOs |

### 5. `api-gateway` ([`api-gateway/pom.xml`](api-gateway/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| Gateway Server WebFlux | `org.springframework.cloud:spring-cloud-starter-gateway-server-webflux` | Non-blocking reactive API Gateway (`spring-cloud.version: 2026.0.0`, commit `4c29fd1`) |
| Spring WebClient | `org.springframework.boot:spring-boot-starter-webclient` | Reactive HTTP client inside `JwtValidationGatewayFilterFactory` calling `auth-service /validate` (commit `1d77384`) |
| Test Starters | `spring-boot-starter-test`, `io.projectreactor:reactor-test` (`test`) | Reactive testing support |

### 6. `integration-tests` ([`integration-tests/pom.xml`](integration-tests/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| REST Assured | `io.rest-assured:rest-assured` (via `rest-assured-bom:6.3.0`, `test`) | Fluent `given().when().then()` HTTP client and Hamcrest response matchers (commit `023f775`) |
| JUnit Jupiter | `org.junit.jupiter:junit-jupiter:6.1.3` (`test`) | JUnit `@BeforeAll` and `@Test` runner lifecycle |
| Surefire Plugin | `org.apache.maven.plugins:maven-surefire-plugin:3.5.3` | Executes `*Test.java` suites and emits TXT/XML reports |

### 7. `Infrastructure` ([`Infrastructure/pom.xml`](Infrastructure/pom.xml))

| Dependency / Plugin | Group & Artifact | Why It Is Used |
| :--- | :--- | :--- |
| AWS CDK v2 | `software.amazon.awscdk:aws-cdk-lib:2.279.0` | Defines VPC, RDS, MSK, ECS Fargate, Cloud Map, IAM, Lambda, and ALB constructs in `LocalStack.java` |
| Constructs | `software.constructs:constructs:[10.0.0,11.0.0)` | Core CDK construct tree library |
| Exec Maven Plugin | `org.codehaus.mojo:exec-maven-plugin:3.1.0` | Executes `<mainClass>com.ashu.LocalStack</mainClass>` (`mvn exec:java`) to synthesize `./cdk.out/local.template.json` (commit `95e782b`) |

---

## 4. Spring OpenAPI / Swagger Documentation

OpenAPI 3 documentation is enabled via `org.springdoc:springdoc-openapi-starter-webmvc-ui:3.2.1` across `patient-service`, `auth-service`, and `billing-service`.

### Controller & Endpoint Annotations

1. **`patient-service`** — [`PatientController.java`](patient-service/src/main/java/com/ashu/patientservice/Controller/PatientController.java) (commit `c6546d1`):
   - Class-level `@Tag(name = "Patient", description = "API for managing Patients")`
   - Endpoint `@Operation` annotations:
     - `GET /patients/findAll` → `@Operation(summary = "get all patients")`
     - `POST /patients/add` → `@Operation(summary = "adding patient")`
     - `PUT /patients/{id}/update` → `@Operation(summary = "updating the patient details")`
     - `DELETE /patients/{id}/delete` → `@Operation(summary = "deleting patients")`
2. **`auth-service`** — [`AuthController.java`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java) (commits `a5f7505`, `db99215`, `f8e200d`):
   - `POST /login` → `@Operation(summary = "for generation of tokken")`
   - `POST /register` → `@Operation(summary = "Adding new user to Data base")`
   - `GET /validate` → `@Operation(summary = "Validate token")`

### Gateway Routing for OpenAPI Specs

Because `patient-service` (`4000`) and `auth-service` (`4005`) are internal-only behind the gateway in both Docker Compose and AWS ECS, [`application.yml`](api-gateway/src/main/resources/application.yml) and [`application-prod.yml`](api-gateway/src/main/resources/application-prod.yml) expose dedicated unauthenticated `RewritePath` routes:
- `GET http://<gateway>/api-docs/patients` → rewrites path to `/v3/api-docs` on `patient-service:4000` (commit `17f7361`)
- `GET http://<gateway>/api-docs/auth` → rewrites path to `/v3/api-docs` on `auth-service:4005` (commit `9ef36f4`)

> **Production Health Check Reuse:** In both AWS CDK ([`LocalStack.java`](Infrastructure/src/main/java/com/ashu/LocalStack.java#L345-L348)) and Terraform ([`terraform/001/main.tf`](terraform/001/main.tf#L574-L579)), the ALB target group pings `GET /api-docs/auth` (expecting HTTP `200`) to verify that both `api-gateway` and downstream Cloud Map DNS routing to `auth-service` are healthy.

---

## 5. Inter-Service Communication Mechanisms

| Communication Path | Mechanism | Protocol / Payload | Sync vs Async | Coupling & Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `patient-service` → `billing-service` | **gRPC Blocking Stub** (`:9001`) | HTTP/2 + `proto3` (`BillingService`) | Synchronous | Tight request/response RPC to create a billing account when a patient is added |
| `patient-service` → `analytics-service` | **Apache Kafka** (`:9092`) | TCP binary `byte[]` + `proto3` (`PatientEvent`) | Asynchronous | Decoupled pub/sub via topic `patient` |
| `api-gateway` → `auth-service` | **Spring WebFlux `WebClient`** (`:4005`) | HTTP/1.1 (`GET /validate`) | Synchronous (non-blocking I/O) | Gateway filter validates JWTs before forwarding protected routes |
| `api-gateway` → `patient-service` / `auth-service` | **Spring Cloud Gateway Proxy** | HTTP reverse proxy (`StripPrefix=1`) | Synchronous (non-blocking I/O) | Edge routing over Docker DNS (`service:port`) or AWS Cloud Map (`service.patient-management.local:port`) |

### Synchronous gRPC Implementation (`patient-service` ↔ `billing-service`)

1. **Shared `.proto` Contract** ([`billing-service/src/main/proto/billing_service.proto`](billing-service/src/main/proto/billing_service.proto), mirrored in [`patient-service/src/main/proto/billing_service.proto`](patient-service/src/main/proto/billing_service.proto) in commit `7676361`):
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
   Running `mvn compile` triggers `io.github.ascopes:protobuf-maven-plugin` to generate `billing.BillingServiceGrpc`, `billing.BillingRequest`, and `billing.BillingResponse`.

2. **Server Side (`billing-service`)**:
   - [`billing-service/src/main/resources/application.properties`](billing-service/src/main/resources/application.properties) binds HTTP to `4001` and the gRPC server to `spring.grpc.server.port=9001` (commit `67b3861`).
   - [`BillingGrpcService.java`](billing-service/src/main/java/com/ashu/billingservice/grpc/BillingGrpcService.java) (commit `5db9090`) is annotated with `@GrpcService` (`org.springframework.grpc.server.service.GrpcService`) and extends `BillingServiceGrpc.BillingServiceImplBase`. It overrides `createBillingAccount(BillingRequest, StreamObserver<BillingResponse>)`, logs the request, builds `BillingResponse` (`accountId = "1234"`, `status = "ACTIVE"`), emits it with `responseObserver.onNext(response)`, and closes the RPC with `responseObserver.onCompleted()`.

3. **Client Side (`patient-service`)**:
   - [`BillingServiceGrpcClient.java`](patient-service/src/main/java/com/ashu/patientservice/grpc/BillingServiceGrpcClient.java) (commit `11844d2`) injects:
     - `@Value("${billing.service.address:localhost}") String serverAddress`
     - `@Value("${billing.service.grpc.port:9001}") int serverPort`
     - Overridden via `BILLING_SERVICE_ADDRESS=billing-service` in Docker Compose (`b7b6af6`) and `billing-service.patient-management.local` in AWS ECS.
   - Opens a plaintext gRPC `ManagedChannel` (`ManagedChannelBuilder.forAddress(serverAddress, serverPort).usePlaintext().build()`) and creates `BillingServiceGrpc.newBlockingStub(managedChannel)`.
   - [`PatientService.setPatient(...)`](patient-service/src/main/java/com/ashu/patientservice/Service/PatientService.java#L52-L64) calls `billingServiceGrpcClient.createBillingAccount(newPatient.getId().toString(), newPatient.getName(), newPatient.getEmail())` synchronously right after persisting the `Patient` entity (commit `b13c2d2`).

---

## 6. Kafka Producer & Consumer Implementation

### Broker Topologies
- **Local Docker Compose ([`docker-compose.yaml`](docker-compose.yaml#L91-L110))**:
  Runs `apache/kafka:latest` (`kafka-server`) in **KRaft mode** (`KAFKA_PROCESS_ROLES: broker,controller`, `KAFKA_NODE_ID: 0`, `KAFKA_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093`, no Zookeeper) with dual listeners:
  - `PLAINTEXT://kafka:9092` — internal Docker network traffic (`patient-service` and `analytics-service`)
  - `EXTERNAL://localhost:9094` — host-machine development traffic
- **AWS Cloud ([`terraform/001/main.tf`](terraform/001/main.tf#L276-L315) & [`LocalStack.java`](Infrastructure/src/main/java/com/ashu/LocalStack.java#L146-L176))**:
  Provisions **Amazon MSK** (`kafka-cluster`) running Kafka **`4.2.x.kraft`** across 2 `kafka.m5.xlarge` brokers in private subnets with `client_broker = "TLS_PLAINTEXT"` (`9092`) and a custom `MSK Configuration` (`patient-management-msk-config`) setting `auto.create.topics.enable=true` so topic `patient` auto-creates on first publish/subscribe.
- **Kafka Client Compatibility**: Spring Boot `4.2.0` pulls `spring-kafka:4.2.0` and `org.apache.kafka:kafka-clients:4.4.0`, which negotiates API versions cleanly with `4.2.x.kraft` brokers.

### Shared Protobuf Event Contract (`patient_event.proto`)
Identical contracts live in [`patient-service`](patient-service/src/main/proto/patient_event.proto) (commit `bffe332`) and [`analytics-service`](analytics-service/src/main/proto/patient_event.proto) (commit `6df04ab`):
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
- **Configuration** ([`patient-service/src/main/resources/application.properties`](patient-service/src/main/resources/application.properties#L20-L22), commit `54f29f4`):
  - `spring.kafka.bootstrap-servers=localhost:9094` (overridden by `SPRING_KAFKA_BOOTSTRAP_SERVERS` in Docker/AWS)
  - `spring.kafka.producer.key-serializer= org.apache.kafka.common.serialization.StringSerializer`
  - `spring.kafka.producer.value-serializer= org.apache.kafka.common.serialization.ByteArraySerializer`
- **Code** ([`KafkaProducer.java`](patient-service/src/main/java/com/ashu/patientservice/kafka/KafkaProducer.java), commit `cb1d01b`):
  - Constructor-injects `KafkaTemplate<String, byte[]>`.
  - `sendEvent(Patient patient)` builds a `PatientEvent` (`patientId`, `name`, `email`, `eventType = "Patient_Created"`) and invokes `kafkaTemplate.send("patient", event.toByteArray())` inside a `try/catch` block.
  - Called in `PatientService.setPatient(...)` after DB persistence and gRPC billing creation (commit `657c3a9`).

### Consumer (`analytics-service`)
- **Configuration** ([`analytics-service/src/main/resources/application.properties`](analytics-service/src/main/resources/application.properties#L5-L7), commit `4c6410e`):
  - `spring.kafka.bootstrap-servers= localhost:9092` (overridden by `SPRING_KAFKA_BOOTSTRAP_SERVERS` in Docker/AWS)
  - `spring.kafka.consumer.key-deserializer= org.apache.kafka.common.serialization.StringDeserializer`
  - `spring.kafka.consumer.value-deserializer= org.apache.kafka.common.serialization.ByteArrayDeserializer`
- **Code** ([`KafkaConsumer.java`](analytics-service/src/main/java/com/ashu/analyticsservice/Kafka/KafkaConsumer.java), commit `d704579`):
  - Annotates `consumeEvent(byte[] event)` with `@KafkaListener(topics="patient", groupId = "analytics-service")`.
  - Parses raw bytes via `PatientEvent.parseFrom(event)` and logs `PatientId`, `PatientName`, `PatientEmail`, and `EventType` (catching `InvalidProtocolBufferException`).

---

## 7. API Gateway Configuration, Routing & Filtering

`api-gateway` runs on port **`4004`** using `spring-cloud-starter-gateway-server-webflux` (migrated from `.properties` to `.yml` in commit `459cc59`).

### Route Definitions ([`application.yml`](api-gateway/src/main/resources/application.yml) & [`application-prod.yml`](api-gateway/src/main/resources/application-prod.yml))

| Route ID | Predicate | Docker URI (`application.yml`) | AWS ECS URI (`application-prod.yml` / `SPRING_APPLICATION_JSON`) | Filters |
| :--- | :--- | :--- | :--- | :--- |
| `auth-service-route` | `Path=/auth/**` | `http://auth-service:4005` | `http://auth-service.patient-management.local:4005` | `StripPrefix=1` |
| `patient-service-route` | `Path=/api/patients/**` | `http://patient-service:4000` | `http://patient-service.patient-management.local:4000` | `StripPrefix=1`, `JwtValidation` |
| `api-docs-patient-route` | `Path=/api-docs/patients` | `http://patient-service:4000` | `http://patient-service.patient-management.local:4000` | `RewritePath=/api-docs/patients,/v3/api-docs` |
| `api-docs-auth-route` | `Path=/api-docs/auth` | `http://auth-service:4005` | `http://auth-service.patient-management.local:4005` | `RewritePath=/api-docs/auth,/v3/api-docs` |

- `auth-service-route` deliberately omits `JwtValidation` so callers can invoke `/auth/login` and `/auth/register` to obtain credentials/tokens (commit `9ef36f4`).
- `patient-service-route` strips the `/api` segment (`/api/patients/**` → `/patients/**`) and enforces `JwtValidation` before forwarding.

### Custom `JwtValidation` Filter & Exception Advice

- **[`JwtValidationGatewayFilterFactory.java`](api-gateway/src/main/java/com/ashu/apigateway/filter/JwtValidationGatewayFilterFactory.java)** (commit `bcfb6fd`):
  1. Extends `AbstractGatewayFilterFactory<Object>` (Spring Cloud Gateway strips `GatewayFilterFactory` so `JwtValidation` works by name in YAML/JSON).
  2. Injects `WebClient.Builder` with `@Value("${auth.service.url}")` (`AUTH_SERVICE_URL`).
  3. Extracts `HttpHeaders.AUTHORIZATION` from `ServerWebExchange`; if null or missing the `"Bearer "` prefix, immediately returns `401 Unauthorized` (`exchange.getResponse().setComplete()`).
  4. Calls `webClient.get().uri("validate").header(HttpHeaders.AUTHORIZATION, token).retrieve().toBodilessEntity().then(chain.filter(exchange))`.
- **[`JwtValidationException.java`](api-gateway/src/main/java/com/ashu/apigateway/Exception/JwtValidationException.java)** (commit `67ca230`):
  - `@RestControllerAdvice` handling `WebClientResponseException.Unauthorized` and converting downstream `401` rejections from `auth-service` into a clean `401 Unauthorized` `Mono<Void>` response.

---

## 8. JWT Token Generation, Validation & User Registration (`auth-service`)

### 1. Security Configuration & BCrypt Hashing ([`SecurityConfig.java`](auth-service/src/main/java/com/ashu/authservice/Config/SecurityConfig.java))
- Disables CSRF (`AbstractHttpConfigurer::disable`) and configures `.anyRequest().permitAll()` in `SecurityFilterChain` (commit `ad573e1`) so `/login`, `/register`, and `/validate` operate as stateless REST endpoints while `api-gateway` gates downstream services.
- Registers a single `@Bean PasswordEncoder` (`new BCryptPasswordEncoder()`), refactored in `6493802` and subsequent cleanup so both `AuthService` (authentication) and `UserService` (registration) inject the exact same BCrypt singleton.

### 2. Secret Loading & HMAC Key Creation ([`JwtUtil.java`](auth-service/src/main/java/com/ashu/authservice/Utill/JwtUtil.java))
- Injects `@Value("${jwt.secret}") String secret` (commit `862d958`), Base64-decodes it (`Base64.getDecoder().decode(...)`), and creates a cryptographic HMAC-SHA `SecretKey` via `Keys.hmacShaKeyFor(keyBytes)`.
- Secret injection across environments:
  - **Local IDE / Maven** ([`auth-service/src/main/resources/application.properties`](auth-service/src/main/resources/application.properties), commit `9f38ad0`): `spring.config.import=optional:file:.env[.properties],optional:file:auth-service/.env[.properties]` and `jwt.secret=${JWT_SECRET}`.
  - **Docker Compose** ([`docker-compose.yaml`](docker-compose.yaml#L78)): `JWT_SECRET: ${JWT_SECRET}` from the gitignored root `.env`.
  - **Terraform (`terraform/001`)**: Passed via `var.jwt_secret` (`sensitive = true`, loaded automatically from gitignored `terraform.tfvars` or `TF_VAR_jwt_secret`).

### 3. Token Generation Flow (`POST /login` / `POST /auth/login`)
1. [`AuthController.login`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java#L28-L41) validates [`LoginRequestDTO`](auth-service/src/main/java/com/ashu/authservice/DTO/LoginRequestDTO.java) (`email`: `@Email`, `@NotBlank`; `password`: `@NotBlank`, `@Size(min = 8)`).
2. [`AuthService.authenticate`](auth-service/src/main/java/com/ashu/authservice/Service/AuthService.java#L32-L39) (commit `bdbfb64`) looks up the user via [`UserService.findByEmail`](auth-service/src/main/java/com/ashu/authservice/Service/UserService.java), verifies `passwordEncoder.matches(rawPassword, user.getPassword())`, and invokes `jwtUtil.generateToken(u.getEmail(), u.getRole())`.
3. [`JwtUtil.generateToken`](auth-service/src/main/java/com/ashu/authservice/Utill/JwtUtil.java#L29-L38) (commit `bbad1a9`) builds a compact JWT:
   - `subject`: user's email (`sub`)
   - `claim("role", role)`: user's role (`"ADMIN"`, etc.)
   - `issuedAt`: current `Date` (`iat`)
   - `expiration`: 10 hours (`System.currentTimeMillis() + 1000 * 60 * 60 * 10`, `exp`)
   - Signed with `secretKey` (`HS256`).
4. Returns `200 OK` with [`LoginResponseDTO(token)`](auth-service/src/main/java/com/ashu/authservice/DTO/LoginResponseDTO.java), or `401 Unauthorized` on invalid credentials.

### 4. Token Validation Flow (`GET /validate`)
1. [`AuthController.validateToken`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java#L51-L62) (commit `db99215`) requires an `Authorization` header starting with `"Bearer "` and forwards `authHeader.substring(7)` to [`AuthService.validateToken`](auth-service/src/main/java/com/ashu/authservice/Service/AuthService.java#L41-L49) (commit `fada09e`).
2. [`JwtUtil.validateToken`](auth-service/src/main/java/com/ashu/authservice/Utill/JwtUtil.java#L40-L52) (commit `23dc404`) verifies signature and claims:
   ```java
   Jwts.parser().verifyWith((SecretKey) secretKey)
           .build()
           .parseSignedClaims(substring);
   ```
   catching `SignatureException` (`"Invalid JWT signature"`) and `JwtException` (`"Invalid JWT token"`).
3. Returns `200 OK` when valid or `401 Unauthorized` when invalid/expired.

### 5. User Registration Flow (`POST /register` / `POST /auth/register`)
Added after `v2.0.0` (commits `c86ebb9`, `f8e200d`, `9e8ff0a`):
- [`UserRequestDTO.java`](auth-service/src/main/java/com/ashu/authservice/Model/UserRequestDTO.java) validates `email` (`@NotBlank`, `@Email`), `password` (`@NotBlank`, `@Size(min = 8)`), and `role` (`@NotBlank`).
- [`AuthController.createUser`](auth-service/src/main/java/com/ashu/authservice/Controller/AuthController.java#L44-L48) calls [`UserService.createUser`](auth-service/src/main/java/com/ashu/authservice/Service/UserService.java#L29-L41), which encodes the password with the injected `PasswordEncoder` and saves the new `User` entity to PostgreSQL.

---

## 9. Integration Testing with REST Assured

The [`integration-tests`](integration-tests) module runs black-box HTTP integration tests using **REST Assured `6.3.0`**, **JUnit Jupiter `6.1.3`**, and **Maven Surefire `3.5.3`** against `http://localhost:4004/`.

### [`AuthIntegrationTest.java`](integration-tests/src/test/java/AuthIntegrationTest.java) (commit `db18e1e`)
- `@BeforeAll` sets `RestAssured.baseURI = "http://localhost:4004/";`.
- **`shouldReturnOkWithValidToken()`**: Sends `POST /auth/login` with seeded user `testuser@test.com` / `password123` (`Content-Type: application/json`), asserts `statusCode(200)` and `body("token", notNullValue())`, extracts the `Response`, and prints the generated JWT.
  - **Recorded Surefire Output** ([`AuthIntegrationTest.txt`](integration-tests/target/surefire-reports/AuthIntegrationTest.txt) & [`TEST-AuthIntegrationTest.xml`](integration-tests/target/surefire-reports/TEST-AuthIntegrationTest.xml), committed in `b25134b`): `Tests run: 1, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 1.517 s`.
- **`shouldReturnUnauthorizedOnInValidToken()`**: Sends `POST /auth/login` with invalid credentials (`invalid@test.com` / `invalid23`) and asserts `statusCode(401)`.

### [`PatientIntegrationTest.java`](integration-tests/src/test/java/PatientIntegrationTest.java) (commit `390d430`)
- `@BeforeAll` sets `RestAssured.baseURI = "http://localhost:4004/";`.
- **`shouldReturnPatientsWithToken()`**:
  1. Authenticates via `POST /auth/login` and extracts the JWT using `.jsonPath().get("token")`.
  2. Sends `GET /api/patients/findAll` with `.header("Authorization", "Bearer " + token)` and asserts `statusCode(200)` and `.body("patients", notNullValue())`.
  *(Note: [`PatientController.getAllPatients()`](patient-service/src/main/java/com/ashu/patientservice/Controller/PatientController.java#L27-L31) returns a top-level JSON array `List<PatientDTO>` rather than a `{"patients": [...]}` wrapper object, and no Surefire report for `PatientIntegrationTest` is stored under `integration-tests/target/surefire-reports`.)*

---

## 10. Detailed Reference of Every Service

### 1. `patient-service`
- **Port**: `4000` (internal only in Compose & AWS) | **Database**: `patient-service-db` (`postgres:16`, DB `db` locally / `patientservicedb` in AWS)
- **Entity** ([`Patient.java`](patient-service/src/main/java/com/ashu/patientservice/Model/Patient.java)): `UUID id` (`GenerationType.AUTO`—fixed in `648ab86`), `String name`, `String email` (`@Email`, `@Column(unique = true)`), `String address`, `LocalDate dateOfBirth` (`09b3a0f`), `LocalDateTime registered_Date` (`@CreationTimestamp`).
- **Repository** ([`PatientRepository.java`](patient-service/src/main/java/com/ashu/patientservice/Repository/PatientRepository.java)): `existsByEmail(String)` (`31def86`) and `existsByEmailAndIdNot(String, UUID)` (`da7fa94` so updates don't collide with the patient's own email).
- **DTOs & Mapper**: [`PatientRequestDTO.java`](patient-service/src/main/java/com/ashu/patientservice/Controller/PatientRequestDTO.java), [`PatientDTO.java`](patient-service/src/main/java/com/ashu/patientservice/DTO/PatientDTO.java) (omits `registered_Date`), and [`PatientMapper.java`](patient-service/src/main/java/com/ashu/patientservice/mapper/PatientMapper.java).
- **REST Endpoints** (`/patients` directly, or `/api/patients` via gateway):
  - `GET /patients/findAll` → `200 OK` (`List<PatientDTO>`)
  - `POST /patients/add` → `202 Accepted` (`PatientDTO`): checks duplicate email → saves `Patient` → calls gRPC `CreateBillingAccount` → sends Kafka `Patient_Created`
  - `PUT /patients/{id}/update` → `202 Accepted` (`PatientDTO`): checks ID & `existsByEmailAndIdNot`
  - `DELETE /patients/{id}/delete` → `200 OK` (`"Deleted"`)
- **Exception Handling** ([`GlobalExceptionHandler.java`](patient-service/src/main/java/com/ashu/patientservice/Exception/GlobalExceptionHandler.java)): Returns `400 Bad Request` for `MethodArgumentNotValidException` (field-to-message map from `8ccb643`), `EmailAlreadyExitsException`, and `PatientNotFoundException`.
- **Seed Data** ([`patient-service/src/main/resources/data.sql`](patient-service/src/main/resources/data.sql)): Idempotently inserts **15 patients** (`John Doe` → `Isabella Walker`) using `WHERE NOT EXISTS`.

### 2. `billing-service`
- **Ports**: `4001` (HTTP), `9001` (gRPC)
- **Responsibilities**: Implements `BillingService` RPC (`CreateBillingAccount`) via [`BillingGrpcService.java`](billing-service/src/main/java/com/ashu/billingservice/grpc/BillingGrpcService.java) on gRPC port `9001`, returning `BillingResponse(accountId="1234", status="ACTIVE")`.

### 3. `analytics-service`
- **Port**: `4002`
- **Responsibilities**: Consumes `byte[]` records from Kafka topic `patient` (`groupId = "analytics-service"`) in [`KafkaConsumer.java`](analytics-service/src/main/java/com/ashu/analyticsservice/Kafka/KafkaConsumer.java), parses `PatientEvent` via Protobuf, and logs decoded attributes.

### 4. `auth-service`
- **Port**: `4005` (internal only in Compose & AWS) | **Database**: `auth-service-db` (`postgres:16`, DB `auth` locally / `authservicedb` in AWS)
- **Entity & Seed Data**: [`User.java`](auth-service/src/main/java/com/ashu/authservice/Model/User.java) (`users` table: `UUID id`, unique `@Email email`, BCrypt `password`, `role`). [`data.sql`](auth-service/src/main/resources/data.sql) seeds `testuser@test.com` (`password123`, role `ADMIN`).
- **Endpoints** (`/` directly, or `/auth/**` via gateway): `POST /login`, `POST /register`, `GET /validate`.

### 5. `api-gateway`
- **Port**: `4004`
- **Responsibilities**: Reactive Spring Cloud Gateway entry point handling path stripping/rewriting, `JwtValidationGatewayFilterFactory`, `JwtValidationException` (`401` mapping), Docker routing (`application.yml`), and AWS Cloud Map routing (`application-prod.yml`).

### 6. `integration-tests`
- Standalone Maven test module driving REST Assured `6.3.0` + JUnit Jupiter `6.1.3` HTTP verification against `http://localhost:4004/`.

---

## 11. Terraform AWS Infrastructure & Resource Allocation (`terraform/001/main.tf`)

[`terraform/001/main.tf`](terraform/001/main.tf) (added in commit `b45c280`, locked to `hashicorp/aws:6.75.0` via [`.terraform.lock.hcl`](terraform/001/.terraform.lock.hcl)) provisions **77 AWS resources** across **52 HCL `resource` blocks** (plus 3 `data` sources and 6 `output`s) in `ap-south-1`.

### A. Inputs, Data Sources & Secrets Handling
- **Variables**:
  - `aws_region` (`string`, default `"ap-south-1"`)
  - `jwt_secret` (`string`, `sensitive = true`, auto-loaded from gitignored [`terraform/001/terraform.tfvars`](terraform/001/terraform.tfvars) or `TF_VAR_jwt_secret`)
  - `msk_ebs_volume_size` (`number`, default `20` GiB per broker—explicitly sized to avoid AWS MSK's 1000 GiB default EBS allocation)
- **Data Sources**:
  - `data.aws_availability_zones.available` (`state = "available"`) → `local.azs = slice(..., 0, 2)` dynamically selects 2 Availability Zones (`ap-south-1a`, `ap-south-1b`).
  - `data.aws_iam_policy_document.ecs_tasks_assume` & `ecs_db_secrets_access`.

### B. VPC, Subnet Placement & Network Allocation (**15 Resources**)

The VPC (`10.0.0.0/16`, `enable_dns_support = true`, `enable_dns_hostnames = true`, tagged `Name = "PatientManagementSystem"`) is partitioned via `cidrsubnet(aws_vpc.main.cidr_block, 2, ...)` into **4 `/18` subnets** (16,384 IPs each) across 2 AZs:

| Subnet Group | Logical Resource | AZ | CIDR Block | Auto Public IP | Route Table Target (`0.0.0.0/0`) | What Is Placed Here |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Public Subnet 1** | `aws_subnet.public[0]` | AZ 0 | `10.0.0.0/18` | `true` | `aws_internet_gateway.main` | Public ALB node 1 + `aws_nat_gateway.main[0]` + `aws_eip.nat[0]` |
| **Public Subnet 2** | `aws_subnet.public[1]` | AZ 1 | `10.0.64.0/18` | `true` | `aws_internet_gateway.main` | Public ALB node 2 + `aws_nat_gateway.main[1]` + `aws_eip.nat[1]` |
| **Private Subnet 1** | `aws_subnet.private[0]` | AZ 0 | `10.0.128.0/18` | `false` | `aws_nat_gateway.main[0]` | RDS Subnet Group, MSK Broker 1, Private ECS Fargate tasks |
| **Private Subnet 2** | `aws_subnet.private[1]` | AZ 1 | `10.0.192.0/18` | `false` | `aws_nat_gateway.main[1]` | RDS Subnet Group, MSK Broker 2, Private ECS Fargate tasks |

```mermaid
flowchart TB
    IGW["Internet Gateway (PatientManagementSystem-igw)"]

    subgraph VPC["VPC 10.0.0.0/16 (PatientManagementSystem)"]
        subgraph AZ1["Availability Zone 1 (local.azs[0])"]
            PUB1["Public Subnet 1 (10.0.0.0/18)<br/>ALB Node 1 + NAT Gateway 1 + EIP 1"]
            PRIV1["Private Subnet 1 (10.0.128.0/18)<br/>ECS Tasks + MSK Broker 1 + RDS Subnet Group"]
        end
        subgraph AZ2["Availability Zone 2 (local.azs[1])"]
            PUB2["Public Subnet 2 (10.0.64.0/18)<br/>ALB Node 2 + NAT Gateway 2 + EIP 2"]
            PRIV2["Private Subnet 2 (10.0.192.0/18)<br/>ECS Tasks + MSK Broker 2 + RDS Subnet Group"]
        end
    end

    IGW --> PUB1
    IGW --> PUB2
    PUB1 -->|"0.0.0.0/0 outbound"| PRIV1
    PUB2 -->|"0.0.0.0/0 outbound"| PRIV2
```

> **Why Private Subnets Need NAT Gateways:** All 5 ECS Fargate services run with `assign_public_ip = false` inside `aws_subnet.private[*]` for isolation. The per-AZ NAT Gateways (`aws_nat_gateway.main[0..1]`) allow ECS tasks to pull Docker Hub images (`ashutoshdocker91/*:latest`), emit CloudWatch logs, and fetch Secrets Manager credentials without exposing any backend container to the public internet.

### C. Stateful Data Tier: RDS PostgreSQL (`7 Resources`) & Amazon MSK (`4 Resources`)

| Tier | Terraform Resource(s) | Exact AWS Allocation / SKU | Security & Credential Wiring |
| :--- | :--- | :--- | :--- |
| **Auth DB** | `aws_db_instance.auth_service_db` | `patient-management-auth-db`, PostgreSQL `16.11`, `db.t3.micro`, `20` GiB encrypted EBS, DB `authservicedb`, `publicly_accessible = false`, `skip_final_snapshot = true` | Placed in `aws_db_subnet_group.rds` (private subnets); `manage_master_user_password = true` generates an AWS Secrets Manager secret (`admin_user`) |
| **Patient DB** | `aws_db_instance.patient_service_db` | `patient-management-patient-db`, PostgreSQL `16.11`, `db.t3.micro`, `20` GiB encrypted EBS, DB `patientservicedb`, `publicly_accessible = false`, `skip_final_snapshot = true` | Same subnet group + Secrets Manager password management (`admin_user`) |
| **Kafka Cluster** | `aws_msk_cluster.kafka_cluster` + `aws_msk_configuration.kafka_config` | `kafka-cluster`, Kafka `4.2.x.kraft`, `number_of_broker_nodes = 2` (1 per private subnet), `kafka.m5.xlarge`, `var.msk_ebs_volume_size` (`20` GiB/broker) | `client_broker = "TLS_PLAINTEXT"`, `in_cluster = true`; custom configuration enables `auto.create.topics.enable=true` |

### D. Compute Tier: ECS Cluster, Cloud Map DNS, IAM & Fargate Services (**42 Resources**)

- **ECS & Service Discovery**:
  - `aws_ecs_cluster.main` (`patient-management-ecs-cluster`).
  - `aws_service_discovery_private_dns_namespace.local` (`patient-management.local` linked to `aws_vpc.main.id`).
- **IAM Roles**:
  - `aws_iam_role.ecs_task_execution` (`patient-management-ecs-execution-role`): Assumes `ecs-tasks.amazonaws.com`, attaches `AmazonECSTaskExecutionRolePolicy` (CloudWatch Logs + image pulls), plus inline `ecs_db_secrets_access` granting `secretsmanager:GetSecretValue` scoped exclusively to the two RDS Secrets Manager ARNs.
  - `aws_iam_role.ecs_task` (`patient-management-ecs-task-role`): Task runtime role.
- **4 Internal Fargate Services (`for_each = local.fargate_services` → 24 resources)**:
  Each service creates 1 `aws_cloudwatch_log_group` (`/ecs/<name>`, `retention_in_days = 1`), 1 `aws_security_group` + egress rule, 1 `aws_service_discovery_service` (`A` record, `TTL = 60`, `MULTIVALUE`), 1 `aws_ecs_task_definition` (`FARGATE`, `awsvpc`, `256` CPU / `512` MiB RAM), and 1 `aws_ecs_service` (`desired_count = 1`, `assign_public_ip = false`):

| Service (`<name>.patient-management.local`) | Image (`ashutoshdocker91/*`) | Ports | CPU / Memory | Injected Environment & Secrets |
| :--- | :--- | :--- | :--- | :--- |
| `auth-service` | `auth-service:latest` | `4005` | `256` / `512 MiB` | `JWT_SECRET` (`var.jwt_secret`), `SPRING_DATASOURCE_URL` (`authservicedb`), `SPRING_DATASOURCE_PASSWORD` (Secrets Manager `:password::`) |
| `billing-service` | `billing-service:latest` | `4001`, `9001` | `256` / `512 MiB` | Standard gRPC (`9001`) + HTTP (`4001`) |
| `analytics-service` | `analytics-service:latest` | `4002` | `256` / `512 MiB` | `SPRING_KAFKA_BOOTSTRAP_SERVERS` (`aws_msk_cluster.kafka_cluster.bootstrap_brokers`) |
| `patient-service` | `patient-service:latest` | `4000` | `256` / `512 MiB` | `SPRING_KAFKA_BOOTSTRAP_SERVERS`, `BILLING_SERVICE_ADDRESS=billing-service.patient-management.local`, `BILLING_SERVICE_GRPC_PORT=9001`, `SPRING_DATASOURCE_URL` (`patientservicedb`), `SPRING_DATASOURCE_PASSWORD` (Secrets Manager `:password::`) |

### E. Public Entry Tier: ALB & `api-gateway` Fargate Service (**9 Resources**)

- **ALB (`aws_lb.api_gateway`)**: Internet-facing Application Load Balancer (`patient-management-alb`) placed across `aws_subnet.public[*]`, with HTTP listener (`aws_lb_listener.http`) on TCP `80`.
- **Target Group (`aws_lb_target_group.api_gateway`)**: `target_type = "ip"` forwarding to port `4004`, with health checks configured to `GET /api-docs/auth` (`matcher = "200"`, `healthy_threshold = 2`, `unhealthy_threshold = 3`).
- **Gateway ECS Service (`aws_ecs_service.api_gateway`)**: `256` CPU / `512` MiB RAM (`ashutoshdocker91/api-gateway-service:latest`), `health_check_grace_period_seconds = 120`, `depends_on = [aws_lb_listener.http, aws_ecs_service.services]`, configured with `SPRING_PROFILES_ACTIVE=prod`, `AUTH_SERVICE_URL`, `PATIENT_SERVICE_URL`, and `SPRING_APPLICATION_JSON` gateway routes pointing to `*.patient-management.local`.

### F. Zero-Trust Security Group Ingress Matrix

Every service has its own dedicated Security Group (`aws_vpc_security_group_ingress_rule` / `egress_rule`) allowing **only** explicit service-to-service ports:

| Source Security Group / CIDR | Destination Security Group | Protocol / Port | Purpose |
| :--- | :--- | :--- | :--- |
| `0.0.0.0/0` | `alb` (`patient-management-alb-sg`) | `TCP 80` | Public HTTP ingress to Application Load Balancer |
| `alb` (`patient-management-alb-sg`) | `api_gateway` (`api-gateway-sg`) | `TCP 4004` | ALB target forwarding & `/api-docs/auth` health check |
| `api_gateway` | `services["auth-service"]` | `TCP 4005` | `/auth/**` routing & `/validate` JWT checks |
| `api_gateway` | `services["patient-service"]` | `TCP 4000` | Protected `/api/patients/**` routing |
| `services["patient-service"]` | `services["billing-service"]` | `TCP 9001` | Synchronous gRPC `CreateBillingAccount` RPC |
| `services["auth-service"]` | `auth_db` (`auth-service-db-sg`) | `TCP 5432` | PostgreSQL JDBC (`authservicedb`) |
| `services["patient-service"]` | `patient_db` (`patient-service-db-sg`) | `TCP 5432` | PostgreSQL JDBC (`patientservicedb`) |
| `services["patient-service"]` | `msk` (`patient-management-msk-sg`) | `TCP 9092` | Kafka producer (`topic: patient`) |
| `services["analytics-service"]` | `msk` (`patient-management-msk-sg`) | `TCP 9092` | Kafka consumer (`groupId: analytics-service`) |

---

## 12. AWS CDK vs. Terraform Infrastructure Comparison

The repository includes **both** an AWS CDK Java stack ([`Infrastructure/src/main/java/com/ashu/LocalStack.java`](Infrastructure/src/main/java/com/ashu/LocalStack.java) + [`localstack-deploy.sh`](localstack-deploy.sh)) and a Terraform configuration ([`terraform/001/main.tf`](terraform/001/main.tf)):

| Aspect | AWS CDK (`Infrastructure/` + `localstack-deploy.sh`) | Terraform (`terraform/001/main.tf`) |
| :--- | :--- | :--- |
| **Deployment Engine** | `BootstraplessSynthesizer` → `./cdk.out/local.template.json` → `aws cloudformation deploy` | Direct AWS API calls via `hashicorp/aws:6.75.0` |
| **Template Size Handling** | `localstack-deploy.sh` minifies `local.template.json` (56,347 → 41,111 bytes) to stay under CloudFormation's 51,200-byte direct-upload cap | No CloudFormation size limit |
| **MSK Bootstrap Discovery** | Inline Python 3.12 Lambda (`MskBootstrapLookupFn`) + CloudFormation `CustomResource` (`MskBootstrapLookup`) calling `kafka:GetBootstrapBrokers` | Native attribute `aws_msk_cluster.kafka_cluster.bootstrap_brokers` |
| **MSK Broker Storage** | Uses MSK default (`1000` GiB EBS unless overridden in `StorageInfo`) | Explicitly parameterized via `var.msk_ebs_volume_size` (`20` GiB default) |
| **ECS Dependency Ordering** | Uses `CfnResource.addResourceDependency` on `Service` children (`addEcsServiceDependency`) to avoid CloudFormation `F3004` Security Group cycles | Uses `depends_on = [aws_lb_listener.http, aws_ecs_service.services]` cleanly because SG rules are independent resources |
| **Secret Injection (`JWT_SECRET`)** | Passed in `LocalStack.java` | Loaded from gitignored `terraform.tfvars` or `TF_VAR_jwt_secret` (`sensitive = true`) |

---

## 13. Git & GitHub Evolution Timeline

| Milestone / Tag | Commit Range | Dates | Key Commits & Milestones |
| :--- | :--- | :--- | :--- |
| **Repo Bootstrap & `patient-service`** ([PR #1](https://github.com/Prince-decoder/Patient-Management-System/pull/1)) | `c1854cd` → `54f2697` | 2026-12-06 – 2026-12-09 | Bootstrapped `patient-service` (`6a712f8`), fixed UUID `GenerationType.AUTO` (`648ab86`), added `data.sql`, DTOs, mapper, CRUD endpoints, custom exceptions, `existsByEmailAndIdNot` (`da7fa94`), field-level validation (`8ccb643`), OpenAPI `@Tag`/`@Operation` (`7969c5a`, `c6546d1`), switched H2 → PostgreSQL 16 (`55f1bc4`), added `Dockerfile` & `docker-compose.yaml` (`3fa1b97`). Merged via PR #1 (*"Patient Initial Service completed"*). |
| **`v1.0.1`** (`functional billing-service,patient-service and Analytics-service`) | `ea85124` → `fb3a962` | 2026-12-09 – 2026-12-12 | Added `billing-service` (`ea85124`), migrated `net.devh` gRPC → Spring Boot `4.2.0` native gRPC + `protobuf-maven-plugin` (`1d89ae8`), added `BillingGrpcService` & `BillingServiceGrpcClient` (`5db9090`, `11844d2`, `b13c2d2`), added `analytics-service` + Kafka KRaft + `KafkaProducer`/`KafkaConsumer` with `patient_event.proto` (`0cfe13b`–`fb3a962`). |
| **`v1.0.2`** (`full functional till api-gateway`) | `4c29fd1` → `6e8594a` | 2026-12-12 – 2026-12-13 | Added `api-gateway` (`4c29fd1`), converted config to `application.yml` (`459cc59`), added gateway & OpenAPI routes (`17f7361`), added gateway to Compose (`d2681ab`), and commented out direct `4000:4000` host exposure on `patient-service` (`6e8594a`). |
| **`v1.0.3`** (`fully functional auth service`) | `312a2ca` → `db99215` | 2026-12-13 – 2026-12-15 | Added `auth-service` (`312a2ca`), `SecurityConfig` (`ad573e1`), `JwtUtil` signing (`862d958`, `bbad1a9`), `User` model/repo/service, `AuthService.authenticate`, `/login` & seeded admin user (`18b4796`), Postgres config, `Dockerfile`, and `/validate` JWT verification (`23dc404`–`db99215`). |
| **`v2.0.0`** (`Fully functional Patient management system`) & [PR #2](https://github.com/Prince-decoder/Patient-Management-System/pull/2) | `bcfb6fd` → `958f02b` | 2026-12-16 | Added `JwtValidationGatewayFilterFactory` + `JwtValidationException` + `WebClient` (`bcfb6fd`–`1d77384`), wired `/auth/**` & `JwtValidation` filter (`9ef36f4`), added `auth-service` + `auth-service-db` to Compose (`692d0ba`), built `integration-tests` with REST Assured & JUnit 5 (`023f775`–`b25134b`), tagged `v2.0.0`, merged `master` → `main` via PR #2 (*"Full functional patient service"*). |
| **User Registration, `.env` Secrets & Cloud IaC (CDK + Terraform)** | `6493802` → `b45c280` | 2026-12-16 – 2026-12-23 | Added `POST /register`, `UserRequestDTO`, `UserService.createUser`, `spring.config.import` `.env` support, and `${JWT_SECRET}` Compose injection (`6493802`–`2f8a9e1`). Added `application-prod.yml` & `exec-maven-plugin` (`95e782b`), AWS CDK `LocalStack.java` / `localstack-deploy.sh`, and Terraform IaC in `terraform/001/main.tf` (`b45c280`). |

---

## 14. Running Locally & Deploying to AWS

### A. Run Locally with Docker Compose
1. Ensure a root `.env` file exists containing `JWT_SECRET=<your-base64-256bit-secret>`.
2. Start all services:
   ```bash
   docker compose up --build -d
   ```
3. Verify endpoints through `http://localhost:4004`:
   ```bash
   # 1. Login and capture JWT
   TOKEN=$(curl -s -X POST http://localhost:4004/auth/login \
     -H "Content-Type: application/json" \
     -d '{"email":"testuser@test.com","password":"password123"}' | python3 -c "import sys,json; print(json.load(sys.stdin)['token'])")

   # 2. Optional: Register a new user
   curl -i -X POST http://localhost:4004/auth/register \
     -H "Content-Type: application/json" \
     -d '{"email":"newuser@test.com","password":"password123","role":"USER"}'

   # 3. Fetch patients (JWT validated via api-gateway -> auth-service /validate)
   curl -s http://localhost:4004/api/patients/findAll -H "Authorization: Bearer $TOKEN"

   # 4. Create patient (Postgres -> gRPC billing-service -> Kafka patient topic -> analytics-service)
   curl -i -X POST http://localhost:4004/api/patients/add \
     -H "Content-Type: application/json" \
     -H "Authorization: Bearer $TOKEN" \
     -d '{"name":"Alice Tester","email":"alice.tester@example.com","address":"42 Spring Ave","dateOfBirth":"1994-07-19"}'
   ```
4. Run REST Assured integration tests (with Docker Compose running):
   ```bash
   cd integration-tests
   mvn test -Dtest=AuthIntegrationTest
   ```

### B. Deploy to AWS with Terraform (`terraform/001`)
1. Ensure `terraform/001/terraform.tfvars` (gitignored) defines `jwt_secret = "<your-secret>"` (or export `TF_VAR_jwt_secret`).
2. Initialize, preview, and apply:
   ```bash
   cd terraform/001
   terraform init
   terraform plan
   terraform apply
   ```
3. Inspect outputs & test the live ALB URL:
   ```bash
   terraform output
   BASE_URL=$(terraform output -raw api_gateway_url)
   curl -i "$BASE_URL/api-docs/auth"
   ```
4. Tear down all AWS resources when finished:
   ```bash
   terraform destroy
   ```

### C. Deploy to AWS with CDK / CloudFormation (`Infrastructure/`)
```bash
mvn -f Infrastructure/pom.xml clean compile exec:java
./localstack-deploy.sh
```
*(Tear down with `aws cloudformation delete-stack --stack-name patient-management`.)*
