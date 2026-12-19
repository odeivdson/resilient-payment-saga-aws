# resilient-payment-saga-aws

![Status](https://img.shields.io/badge/Status-Ready-brightgreen)
[![CI](https://github.com/odeivdson/resilient-payment-saga-aws/actions/workflows/ci.yml/badge.svg)](https://github.com/odeivdson/resilient-payment-saga-aws/actions/workflows/ci.yml)
![.NET](https://img.shields.io/badge/.NET-10.0-512BD4)
![Go](https://img.shields.io/badge/Go-1.25-00ADD8)
![AWS](https://img.shields.io/badge/Cloud-AWS-orange)
![IaC](https://img.shields.io/badge/IaC-Terraform-purple)
![License](https://img.shields.io/badge/License-MIT-blue)

A resilient, event-driven payment & order processing workflow on AWS implementing the **Transactional Outbox Pattern**, **End-to-End Idempotency**, and **Dead-Letter Queues (DLQ)** — built with **.NET (Clean Architecture / DDD)**, **Go (Outbox Relay & Payment Worker)**, **PostgreSQL**, and **Terraform** to demonstrate production-grade distributed systems design and **AWS Solutions Architect – Associate (SAA-C03)** best practices.

---

## Problem & Solution

In distributed financial and payment workflows, dual-writes between databases and message brokers lead to inconsistent state under partial failures, while network retries can cause duplicate charges.

This project solves both problems by:
- Enforcing **idempotency keys** at the API boundary and persistence layer.
- Applying the **Transactional Outbox Pattern** to guarantee at-least-once event publishing.
- Handling transient failures with exponential backoff retries and isolating poison messages into **SQS Dead-Letter Queues (DLQ)**.
- Provisioning all cloud resources with **Terraform** following **IAM least-privilege** principles.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Client / Caller"] --> APIGW["API Gateway (HTTP API)"]
    APIGW --> OrderSvc[".NET Order API (Clean Arch / DDD)"]
    OrderSvc --> DB["PostgreSQL / RDS (Orders + Outbox + Idempotency)"]
    DB --> Relay["Go Outbox Relay"]
    Relay --> SNS["SNS Topic (order-events)"]
    SNS --> SQS["SQS (payment-processing-queue)"]
    SQS --> Worker["Go Payment Worker"]
    SQS -. "maxReceiveCount = 3" .-> DLQ["SQS Dead-Letter Queue (DLQ)"]
```

---

## AWS SAA-C03 & Architecture Focus

- **Messaging & Decoupling:** Amazon SQS, SNS, DLQ redrive policies.
- **Compute & APIs:** API Gateway, AWS Lambda / ECS.
- **Storage & Consistency:** DynamoDB / RDS with Outbox & Idempotency tables.
- **Security:** IAM Roles & Policies with least privilege.
- **Architecture Governance:** ADRs in [`docs/adr/`](docs/adr/README.md) ([ADR-0001](docs/adr/0001-transactional-outbox-postgresql-go-relay.md), [ADR-0002](docs/adr/0002-sqs-sns-vs-kafka-msk.md), [ADR-0003](docs/adr/0003-idempotency-and-dlq-poison-pill-strategy.md), [ADR-0004](docs/adr/0004-aws-finops-cost-estimation.md)).

---

## Repository Structure

```text
├── .github/workflows/     # CI pipeline (.NET, Go, Terraform validate, Trivy scan)
├── contracts/             # Versioned JSON Schema event contracts (OrderCreated v1)
├── docs/
│   └── adr/               # Architecture Decision Records & FinOps notes
├── infra/
│   ├── localstack/        # LocalStack SNS/SQS/DLQ bootstrap script
│   ├── sql/               # PostgreSQL initial schema & partial outbox index
│   └── terraform/         # AWS infrastructure modules (SNS, SQS/DLQ, KMS, IAM, RDS)
├── src/
│   ├── OrderApi/          # .NET 10 Minimal API (DDD / Clean Architecture + Swagger + xUnit)
│   ├── OutboxRelay/       # Go Outbox Relay (PostgreSQL -> SNS + unit tests)
│   └── PaymentWorker/     # Go Payment Consumer (SQS + Idempotency + DLQ + unit tests)
├── tests/                 # End-to-end integration & DLQ verification scripts
└── docker-compose.yml     # Local environment (PostgreSQL + LocalStack + .NET + Go)
```

---

## Quick Start

### 1. Run the Full Saga Locally (Docker Compose + LocalStack)

**macOS / Linux:**
```bash
# Start PostgreSQL, LocalStack (SNS/SQS/DLQ), OrderApi, OutboxRelay, and PaymentWorker
make up

# Open interactive Swagger UI: http://localhost:8080/swagger

# Run automated E2E verification (Happy Path -> PAID, Idempotency Replay/Conflict, Poison Pill -> DLQ)
make e2e

# Tear down
make down
```

**Windows (PowerShell):**
```powershell
docker compose up -d --build --wait
powershell -ExecutionPolicy Bypass -File .\tests\e2e_smoke.ps1
docker compose down -v
```

### 2. Run Unit Tests & Terraform Validation

```bash
# Run all unit tests (or `make test` on macOS/Linux)
dotnet test src/OrderApi/OrderApi.slnx
(cd src/OutboxRelay && go test -v ./...)
(cd src/PaymentWorker && go test -v ./...)

# Terraform & Trivy IaC security validation (or `make tf-validate` on macOS/Linux)
(cd infra/terraform && terraform init -backend=false && terraform fmt -check -recursive && terraform validate)
trivy config --severity HIGH,CRITICAL infra/terraform
```

---

## Roadmap

- [x] Repository & architecture scope definition
- [x] ADRs (Transactional Outbox, SQS/SNS vs. Kafka, Idempotency & DLQ, FinOps estimate)
- [x] .NET Order API (Clean Architecture, DDD, PostgreSQL Outbox & Idempotency)
- [x] Go Outbox Relay & Payment Worker (SQS/SNS + DLQ poison-pill handling)
- [x] Terraform modules (SNS/SQS + DLQ, KMS, RDS, IAM least privilege, CloudWatch Alarm)
- [x] Local Docker Compose + LocalStack & automated E2E tests for failure/retry scenarios + CI
