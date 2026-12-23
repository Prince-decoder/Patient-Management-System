terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------

variable "aws_region" {
  description = "AWS region to deploy the Patient Management System"
  type        = string
  default     = "ap-south-1"
}

variable "jwt_secret" {
  description = "Base64-encoded HMAC secret for auth-service JWT signing (set via TF_VAR_jwt_secret)"
  type        = string
  sensitive   = true
}

variable "msk_ebs_volume_size" {
  description = "EBS storage size (GiB) per MSK broker node"
  type        = number
  default     = 20
}

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 2)

  # Internal Fargate services mirroring createFargateService() in LocalStack.java
  fargate_services = {
    auth-service = {
      image         = "ashutoshdocker91/auth-service:latest"
      ports         = [4005]
      has_db        = true
      db_endpoint   = aws_db_instance.auth_service_db.address
      db_port       = aws_db_instance.auth_service_db.port
      db_name       = aws_db_instance.auth_service_db.db_name
      db_secret_arn = aws_db_instance.auth_service_db.master_user_secret[0].secret_arn
      kafka_brokers = null
      extra_environment = {
        JWT_SECRET = var.jwt_secret
      }
    }
    billing-service = {
      image             = "ashutoshdocker91/billing-service:latest"
      ports             = [4001, 9001]
      has_db            = false
      db_endpoint       = null
      db_port           = null
      db_name           = null
      db_secret_arn     = null
      kafka_brokers     = null
      extra_environment = {}
    }
    analytics-service = {
      image             = "ashutoshdocker91/analytics-service:latest"
      ports             = [4002]
      has_db            = false
      db_endpoint       = null
      db_port           = null
      db_name           = null
      db_secret_arn     = null
      kafka_brokers     = aws_msk_cluster.kafka_cluster.bootstrap_brokers
      extra_environment = {}
    }
    patient-service = {
      image         = "ashutoshdocker91/patient-service:latest"
      ports         = [4000]
      has_db        = true
      db_endpoint   = aws_db_instance.patient_service_db.address
      db_port       = aws_db_instance.patient_service_db.port
      db_name       = aws_db_instance.patient_service_db.db_name
      db_secret_arn = aws_db_instance.patient_service_db.master_user_secret[0].secret_arn
      kafka_brokers = aws_msk_cluster.kafka_cluster.bootstrap_brokers
      extra_environment = {
        BILLING_SERVICE_ADDRESS   = "billing-service.patient-management.local"
        BILLING_SERVICE_GRPC_PORT = "9001"
      }
    }
  }
}

# ---------------------------------------------------------------------------
# VPC & Networking (matches createVpc with maxAzs = 2)
# ---------------------------------------------------------------------------

resource "aws_vpc" "main" {
  cidr_block           = "10.0.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name = "PatientManagementSystem"
  }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "PatientManagementSystem-igw"
  }
}

resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  availability_zone       = local.azs[count.index]
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 2, count.index)
  map_public_ip_on_launch = true

  tags = {
    Name = "PatientManagementSystem-public-${count.index + 1}"
  }
}

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  availability_zone = local.azs[count.index]
  cidr_block        = cidrsubnet(aws_vpc.main.cidr_block, 2, count.index + 2)

  tags = {
    Name = "PatientManagementSystem-private-${count.index + 1}"
  }
}

resource "aws_eip" "nat" {
  count  = 2
  domain = "vpc"

  tags = {
    Name = "PatientManagementSystem-nat-eip-${count.index + 1}"
  }
}

resource "aws_nat_gateway" "main" {
  count         = 2
  allocation_id = aws_eip.nat[count.index].id
  subnet_id     = aws_subnet.public[count.index].id

  depends_on = [aws_internet_gateway.main]

  tags = {
    Name = "PatientManagementSystem-nat-${count.index + 1}"
  }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = {
    Name = "PatientManagementSystem-public-rt"
  }
}

resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_route_table" "private" {
  count  = 2
  vpc_id = aws_vpc.main.id

  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.main[count.index].id
  }

  tags = {
    Name = "PatientManagementSystem-private-rt-${count.index + 1}"
  }
}

resource "aws_route_table_association" "private" {
  count          = 2
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private[count.index].id
}

# ---------------------------------------------------------------------------
# RDS PostgreSQL 16.11 Databases (matches createDatabaseInstance)
# ---------------------------------------------------------------------------

resource "aws_db_subnet_group" "rds" {
  name       = "patient-management-rds-subnet-group"
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_security_group" "auth_db" {
  name        = "auth-service-db-sg"
  description = "Security group for AuthServiceDb PostgreSQL"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_egress_rule" "auth_db_all" {
  security_group_id = aws_security_group.auth_db.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_security_group" "patient_db" {
  name        = "patient-service-db-sg"
  description = "Security group for PatientServiceDb PostgreSQL"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_egress_rule" "patient_db_all" {
  security_group_id = aws_security_group.patient_db.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_db_instance" "auth_service_db" {
  identifier                  = "patient-management-auth-db"
  engine                      = "postgres"
  engine_version              = "16.11"
  instance_class              = "db.t3.micro"
  allocated_storage           = 20
  storage_encrypted           = true
  db_name                     = "authservicedb"
  username                    = "admin_user"
  manage_master_user_password = true
  db_subnet_group_name        = aws_db_subnet_group.rds.name
  vpc_security_group_ids      = [aws_security_group.auth_db.id]
  publicly_accessible         = false
  skip_final_snapshot         = true
}

resource "aws_db_instance" "patient_service_db" {
  identifier                  = "patient-management-patient-db"
  engine                      = "postgres"
  engine_version              = "16.11"
  instance_class              = "db.t3.micro"
  allocated_storage           = 20
  storage_encrypted           = true
  db_name                     = "patientservicedb"
  username                    = "admin_user"
  manage_master_user_password = true
  db_subnet_group_name        = aws_db_subnet_group.rds.name
  vpc_security_group_ids      = [aws_security_group.patient_db.id]
  publicly_accessible         = false
  skip_final_snapshot         = true
}

# ---------------------------------------------------------------------------
# Amazon MSK Cluster (matches createMskCluster + CfnConfiguration)
# ---------------------------------------------------------------------------

resource "aws_security_group" "msk" {
  name        = "patient-management-msk-sg"
  description = "Security group for MSK Kafka brokers"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_egress_rule" "msk_all" {
  security_group_id = aws_security_group.msk.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_msk_configuration" "kafka_config" {
  name              = "patient-management-msk-config"
  kafka_versions    = ["4.2.x.kraft"]
  server_properties = "auto.create.topics.enable=true\n"
}

resource "aws_msk_cluster" "kafka_cluster" {
  cluster_name           = "kafka-cluster"
  kafka_version          = "4.2.x.kraft"
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type   = "kafka.m5.xlarge"
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.msk.id]

    storage_info {
      ebs_storage_info {
        volume_size = var.msk_ebs_volume_size
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.kafka_config.arn
    revision = aws_msk_configuration.kafka_config.latest_revision
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT"
      in_cluster    = true
    }
  }
}

# ---------------------------------------------------------------------------
# ECS Cluster, Cloud Map Namespace & IAM Roles (matches createEcsCluster)
# ---------------------------------------------------------------------------

resource "aws_ecs_cluster" "main" {
  name = "patient-management-ecs-cluster"
}

resource "aws_service_discovery_private_dns_namespace" "local" {
  name = "patient-management.local"
  vpc  = aws_vpc.main.id
}

data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ecs_task_execution" {
  name               = "patient-management-ecs-execution-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

resource "aws_iam_role_policy_attachment" "ecs_task_execution_default" {
  role       = aws_iam_role.ecs_task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "ecs_db_secrets_access" {
  statement {
    actions = ["secretsmanager:GetSecretValue"]
    resources = [
      aws_db_instance.auth_service_db.master_user_secret[0].secret_arn,
      aws_db_instance.patient_service_db.master_user_secret[0].secret_arn,
    ]
  }
}

resource "aws_iam_role_policy" "ecs_db_secrets_access" {
  name   = "patient-management-ecs-db-secrets"
  role   = aws_iam_role.ecs_task_execution.id
  policy = data.aws_iam_policy_document.ecs_db_secrets_access.json
}

resource "aws_iam_role" "ecs_task" {
  name               = "patient-management-ecs-task-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

# ---------------------------------------------------------------------------
# Internal ECS Fargate Services (auth, billing, analytics, patient)
# ---------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "services" {
  for_each          = local.fargate_services
  name              = "/ecs/${each.key}"
  retention_in_days = 1
}

resource "aws_security_group" "services" {
  for_each    = local.fargate_services
  name        = "${each.key}-sg"
  description = "Security group for ${each.key} ECS Fargate tasks"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_egress_rule" "services_all" {
  for_each          = local.fargate_services
  security_group_id = aws_security_group.services[each.key].id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_service_discovery_service" "services" {
  for_each = local.fargate_services
  name     = each.key

  dns_config {
    namespace_id = aws_service_discovery_private_dns_namespace.local.id

    dns_records {
      ttl  = 60
      type = "A"
    }

    routing_policy = "MULTIVALUE"
  }

  health_check_custom_config {}
}

resource "aws_ecs_task_definition" "services" {
  for_each                 = local.fargate_services
  family                   = "patient-management-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_task_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([
    {
      name      = "${each.key}Container"
      image     = each.value.image
      essential = true

      portMappings = [
        for p in each.value.ports : {
          containerPort = p
          hostPort      = p
          protocol      = "tcp"
        }
      ]

      environment = [
        for k, v in merge(
          each.value.kafka_brokers != null ? {
            SPRING_KAFKA_BOOTSTRAP_SERVERS = each.value.kafka_brokers
          } : {},
          each.value.has_db ? {
            SPRING_DATASOURCE_URL                                = "jdbc:postgresql://${each.value.db_endpoint}:${each.value.db_port}/${each.value.db_name}"
            SPRING_DATASOURCE_USERNAME                           = "admin_user"
            SPRING_JPA_HIBERNATE_DDL_AUTO                        = "update"
            SPRING_SQL_INIT_MODE                                 = "always"
            SPRING_JPA_SHOW_SQL                                  = "true"
            SPRING_DATASOURCE_HIKARI_INITIALIZATION_FAIL_TIMEOUT = "60000"
          } : {},
          each.value.extra_environment
          ) : {
          name  = k
          value = v
        }
      ]

      secrets = each.value.has_db ? [
        {
          name      = "SPRING_DATASOURCE_PASSWORD"
          valueFrom = "${each.value.db_secret_arn}:password::"
        }
      ] : []

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.services[each.key].name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = each.key
        }
      }
    }
  ])

  depends_on = [aws_iam_role_policy.ecs_db_secrets_access]
}

resource "aws_ecs_service" "services" {
  for_each        = local.fargate_services
  name            = each.key
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.services[each.key].arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.services[each.key].id]
    assign_public_ip = false
  }

  service_registries {
    registry_arn = aws_service_discovery_service.services[each.key].arn
  }
}

# ---------------------------------------------------------------------------
# ALB + API Gateway Service (matches createApiGatewayService)
# ---------------------------------------------------------------------------

resource "aws_security_group" "alb" {
  name        = "patient-management-alb-sg"
  description = "Security group for public API Gateway ALB"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_ingress_rule" "alb_http" {
  security_group_id = aws_security_group.alb.id
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 80
  to_port           = 80
  ip_protocol       = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "alb_to_gateway" {
  security_group_id            = aws_security_group.alb.id
  referenced_security_group_id = aws_security_group.api_gateway.id
  from_port                    = 4004
  to_port                      = 4004
  ip_protocol                  = "tcp"
}

resource "aws_security_group" "api_gateway" {
  name        = "api-gateway-sg"
  description = "Security group for api-gateway ECS Fargate tasks"
  vpc_id      = aws_vpc.main.id
}

resource "aws_vpc_security_group_ingress_rule" "api_gateway_from_alb" {
  security_group_id            = aws_security_group.api_gateway.id
  referenced_security_group_id = aws_security_group.alb.id
  from_port                    = 4004
  to_port                      = 4004
  ip_protocol                  = "tcp"
}

resource "aws_vpc_security_group_egress_rule" "api_gateway_all" {
  security_group_id = aws_security_group.api_gateway.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

resource "aws_lb" "api_gateway" {
  name               = "patient-management-alb"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = aws_subnet.public[*].id
}

resource "aws_lb_target_group" "api_gateway" {
  name        = "patient-management-gw-tg"
  port        = 4004
  protocol    = "HTTP"
  target_type = "ip"
  vpc_id      = aws_vpc.main.id

  health_check {
    path                = "/api-docs/auth"
    matcher             = "200"
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.api_gateway.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api_gateway.arn
  }
}

resource "aws_cloudwatch_log_group" "api_gateway" {
  name              = "/ecs/api-gateway"
  retention_in_days = 1
}

resource "aws_ecs_task_definition" "api_gateway" {
  family                   = "patient-management-api-gateway"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_task_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([
    {
      name      = "APIGatewayContainer"
      image     = "ashutoshdocker91/api-gateway-service:latest"
      essential = true

      portMappings = [
        {
          containerPort = 4004
          hostPort      = 4004
          protocol      = "tcp"
        }
      ]

      environment = [
        {
          name  = "SPRING_PROFILES_ACTIVE"
          value = "prod"
        },
        {
          name  = "AUTH_SERVICE_URL"
          value = "http://auth-service.patient-management.local:4005"
        },
        {
          name  = "PATIENT_SERVICE_URL"
          value = "http://patient-service.patient-management.local:4000"
        },
        {
          name = "SPRING_APPLICATION_JSON"
          value = jsonencode({
            spring = {
              cloud = {
                gateway = {
                  server = {
                    webflux = {
                      routes = [
                        {
                          id         = "auth-service-route"
                          uri        = "http://auth-service.patient-management.local:4005"
                          predicates = ["Path=/auth/**"]
                          filters    = ["StripPrefix=1"]
                        },
                        {
                          id         = "patient-service-route"
                          uri        = "http://patient-service.patient-management.local:4000"
                          predicates = ["Path=/api/patients/**"]
                          filters    = ["StripPrefix=1", "JwtValidation"]
                        },
                        {
                          id         = "api-docs-patient-route"
                          uri        = "http://patient-service.patient-management.local:4000"
                          predicates = ["Path=/api-docs/patients"]
                          filters    = ["RewritePath=/api-docs/patients,/v3/api-docs"]
                        },
                        {
                          id         = "api-docs-auth-route"
                          uri        = "http://auth-service.patient-management.local:4005"
                          predicates = ["Path=/api-docs/auth"]
                          filters    = ["RewritePath=/api-docs/auth,/v3/api-docs"]
                        }
                      ]
                    }
                  }
                }
              }
            }
          })
        }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.api_gateway.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "api-gateway"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "api_gateway" {
  name                              = "api-gateway"
  cluster                           = aws_ecs_cluster.main.id
  task_definition                   = aws_ecs_task_definition.api_gateway.arn
  desired_count                     = 1
  launch_type                       = "FARGATE"
  health_check_grace_period_seconds = 120

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.api_gateway.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.api_gateway.arn
    container_name   = "APIGatewayContainer"
    container_port   = 4004
  }

  depends_on = [
    aws_lb_listener.http,
    aws_ecs_service.services,
  ]
}

# ---------------------------------------------------------------------------
# Inter-Service Security Group Ingress Rules
# ---------------------------------------------------------------------------

resource "aws_vpc_security_group_ingress_rule" "auth_db_from_auth" {
  security_group_id            = aws_security_group.auth_db.id
  referenced_security_group_id = aws_security_group.services["auth-service"].id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  description                  = "Allow auth-service to PostgreSQL"
}

resource "aws_vpc_security_group_ingress_rule" "patient_db_from_patient" {
  security_group_id            = aws_security_group.patient_db.id
  referenced_security_group_id = aws_security_group.services["patient-service"].id
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  description                  = "Allow patient-service to PostgreSQL"
}

resource "aws_vpc_security_group_ingress_rule" "billing_grpc_from_patient" {
  security_group_id            = aws_security_group.services["billing-service"].id
  referenced_security_group_id = aws_security_group.services["patient-service"].id
  from_port                    = 9001
  to_port                      = 9001
  ip_protocol                  = "tcp"
  description                  = "Allow patient-service gRPC"
}

resource "aws_vpc_security_group_ingress_rule" "msk_from_patient" {
  security_group_id            = aws_security_group.msk.id
  referenced_security_group_id = aws_security_group.services["patient-service"].id
  from_port                    = 9092
  to_port                      = 9092
  ip_protocol                  = "tcp"
  description                  = "Allow patient-service Kafka producer"
}

resource "aws_vpc_security_group_ingress_rule" "msk_from_analytics" {
  security_group_id            = aws_security_group.msk.id
  referenced_security_group_id = aws_security_group.services["analytics-service"].id
  from_port                    = 9092
  to_port                      = 9092
  ip_protocol                  = "tcp"
  description                  = "Allow analytics-service Kafka consumer"
}

resource "aws_vpc_security_group_ingress_rule" "auth_from_gateway" {
  security_group_id            = aws_security_group.services["auth-service"].id
  referenced_security_group_id = aws_security_group.api_gateway.id
  from_port                    = 4005
  to_port                      = 4005
  ip_protocol                  = "tcp"
  description                  = "Allow api-gateway to auth-service"
}

resource "aws_vpc_security_group_ingress_rule" "patient_from_gateway" {
  security_group_id            = aws_security_group.services["patient-service"].id
  referenced_security_group_id = aws_security_group.api_gateway.id
  from_port                    = 4000
  to_port                      = 4000
  ip_protocol                  = "tcp"
  description                  = "Allow api-gateway to patient-service"
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

output "api_gateway_url" {
  description = "Public URL of the API Gateway Application Load Balancer"
  value       = "http://${aws_lb.api_gateway.dns_name}"
}

output "alb_dns_name" {
  description = "DNS name of the API Gateway ALB"
  value       = aws_lb.api_gateway.dns_name
}

output "msk_bootstrap_brokers" {
  description = "MSK plaintext bootstrap broker endpoints"
  value       = aws_msk_cluster.kafka_cluster.bootstrap_brokers
}

output "auth_db_endpoint" {
  description = "Auth RDS PostgreSQL endpoint"
  value       = aws_db_instance.auth_service_db.endpoint
}

output "patient_db_endpoint" {
  description = "Patient RDS PostgreSQL endpoint"
  value       = aws_db_instance.patient_service_db.endpoint
}

output "ecs_cluster_name" {
  description = "ECS Cluster name"
  value       = aws_ecs_cluster.main.name
}
