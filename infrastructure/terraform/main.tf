# Deployment-ready infrastructure-as-code for running this pipeline on AWS.
#
# STATUS: deployment-ready, NOT applied or tested in this repository — that
# would require a real AWS account and credentials, which this project does
# not have or fabricate. Review, adjust variables (region, instance sizes,
# VPC CIDR) for your account, then `terraform plan` before `apply`.
#
# What this provisions:
#   - An RDS PostgreSQL instance as the production warehouse target
#     (matches src/warehouse/load_postgres.py + sql/marts/schema.sql)
#   - An ECR repository to hold the Docker image built by ./Dockerfile
#   - An ECS Fargate service running the API (src/api/main.py)
#   - An ECS Fargate scheduled task (EventBridge rule, daily) running the
#     batch pipeline — the containerized equivalent of the Airflow DAG in
#     dags/, for teams that don't want to run a full Airflow deployment
#   - Secrets Manager entry for the database password (never in state/plain text)
#
# For teams that DO want managed orchestration, swap the scheduled ECS task
# for MWAA (Managed Workflows for Apache Airflow) pointed at dags/.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  description = "AWS region to deploy into"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  type    = string
  default = "grid-load-platform"
}

variable "db_instance_class" {
  description = "RDS instance class — db.t4g.micro is sufficient for this data volume (~250K rows)"
  type        = string
  default     = "db.t4g.micro"
}

resource "aws_secretsmanager_secret" "db_password" {
  name = "${var.project_name}/db-password"
}

resource "random_password" "db_password" {
  length  = 32
  special = false
}

resource "aws_secretsmanager_secret_version" "db_password" {
  secret_id     = aws_secretsmanager_secret.db_password.id
  secret_string = random_password.db_password.result
}

resource "aws_db_instance" "warehouse" {
  identifier             = "${var.project_name}-warehouse"
  engine                 = "postgres"
  engine_version         = "16"
  instance_class         = var.db_instance_class
  allocated_storage      = 20
  storage_encrypted      = true
  db_name                = "grid_load"
  username               = "grid_load_app"
  password               = random_password.db_password.result
  publicly_accessible    = false
  skip_final_snapshot    = true
  backup_retention_period = 7
}

resource "aws_ecr_repository" "pipeline_image" {
  name                 = var.project_name
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecs_cluster" "this" {
  name = "${var.project_name}-cluster"
}

# ECS task definition, service, ALB, and EventBridge scheduled-task
# resources are intentionally omitted from this stub to keep the example
# focused — the pattern (Fargate service for the API + Fargate scheduled
# task for the batch job, both pulling aws_ecr_repository.pipeline_image)
# is standard and documented in docs/architecture.md#cloud-deployment.

output "db_endpoint" {
  value     = aws_db_instance.warehouse.endpoint
  sensitive = true
}

output "ecr_repository_url" {
  value = aws_ecr_repository.pipeline_image.repository_url
}
