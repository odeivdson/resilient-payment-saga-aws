# resilient-payment-saga-aws

![Status](https://img.shields.io/badge/Status-In%20Progress-yellow)
![AWS](https://img.shields.io/badge/Cloud-AWS-orange)
![IaC](https://img.shields.io/badge/IaC-Terraform-purple)

A resilient, event-driven payment & order processing workflow on AWS implementing the **Transactional Outbox Pattern**, **Idempotency**, and **Dead-Letter Queues (DLQ)** — built to demonstrate production-grade distributed systems design and **AWS Solutions Architect – Associate (SAA-C03)** best practices.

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
    Client["Client / Caller"] --> APIGW["API Gateway"]
    APIGW --> OrderSvc["Order & Payment Service (ECS / Lambda)"]
    OrderSvc --> DB["DynamoDB / RDS (Orders + Outbox)"]
    DB --> Relay["Outbox Relay"]
    Relay --> SNS["SNS Topic / Event Bus"]
    SNS --> SQS["SQS Payment Queue"]
    SQS --> Worker["Payment Processor Worker"]
    SQS -. "Max Retries Exceeded" .-> DLQ["SQS Dead-Letter Queue (DLQ)"]
```

---

## AWS SAA-C03 & Architecture Focus

- **Messaging & Decoupling:** Amazon SQS, SNS, DLQ redrive policies.
- **Compute & APIs:** API Gateway, AWS Lambda / ECS.
- **Storage & Consistency:** DynamoDB / RDS with Outbox & Idempotency tables.
- **Security:** IAM Roles & Policies with least privilege.
- **Architecture Governance:** ADRs in `/docs/adr/` (e.g., SQS vs. Kafka trade-offs, retry/failure handling, and AWS FinOps cost estimation).

---

## Planned Repository Structure

```text
├── docs/
│   └── adr/               # Architecture Decision Records & FinOps notes
├── infra/
│   └── terraform/         # AWS infrastructure modules
├── src/                   # Application services & workers
└── docker-compose.yml     # Local development environment (LocalStack)
```

---

## Roadmap

- [x] Repository & architecture scope definition
- [ ] ADRs (SQS vs. Kafka, Idempotency & Retry strategy, FinOps estimate)
- [ ] Terraform modules (API Gateway, SQS/SNS + DLQ, DynamoDB, IAM)
- [ ] Service & worker implementation with local Docker / LocalStack setup
- [ ] Automated integration tests for failure & retry scenarios
