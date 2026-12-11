# resilient-payment-saga-aws

![Status](https://img.shields.io/badge/Status-In%20Progress-yellow)
![AWS](https://img.shields.io/badge/Cloud-AWS-orange)
![IaC](https://img.shields.io/badge/IaC-Terraform-purple)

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

## Planned Repository Structure

```text
├── docs/
│   └── adr/               # Architecture Decision Records & FinOps notes
├── infra/
│   └── terraform/         # AWS infrastructure modules (SNS, SQS/DLQ, IAM, RDS/ECS)
├── src/
│   ├── OrderApi/          # .NET API (DDD / Clean Architecture)
│   ├── OutboxRelay/       # Go Outbox Relay (PostgreSQL -> SNS/SQS)
│   └── PaymentWorker/     # Go Payment Consumer (SQS + Idempotency + DLQ)
├── tests/                 # Integration & failure/retry tests
└── docker-compose.yml     # Local development environment (PostgreSQL + LocalStack)
```

---

## Roadmap

- [x] Repository & architecture scope definition
- [x] ADRs (Transactional Outbox, SQS/SNS vs. Kafka, Idempotency & DLQ, FinOps estimate)
- [x] .NET Order API (Clean Architecture, DDD, PostgreSQL Outbox & Idempotency)
- [x] Go Outbox Relay & Payment Worker (SQS/SNS + DLQ poison-pill handling)
- [ ] Terraform modules (API Gateway, SQS/SNS + DLQ, RDS, ECS/IAM least privilege)
- [ ] Local Docker Compose + LocalStack & automated integration tests for failure/retry scenarios
