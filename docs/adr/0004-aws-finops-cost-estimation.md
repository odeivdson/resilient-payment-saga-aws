# ADR-0004: AWS FinOps Cost Estimation & Right-Sizing

- **Status:** Accepted
- **Date:** 2026-12-11
- **Authors:** Deivdson Oliveira

## Context

A production-ready AWS architecture must balance **resilience** and **cost efficiency (FinOps)**. Many reference architectures default to expensive always-on components (e.g., multi-AZ NAT Gateways, MSK clusters, oversized RDS instances) that cost hundreds of dollars per month even at low traffic.

This ADR documents the estimated monthly AWS cost (`us-east-1`) for a **low-to-medium workload** (~1M orders/month, ~0.4 req/s average, bursty) and captures the FinOps trade-offs.

## Decision & Monthly Cost Estimate (`us-east-1`)

### Target Baseline Architecture (Dev / Staging / Low-Traffic Prod)

| Component | Configuration | Est. Monthly Cost (USD) | FinOps Notes |
| --- | --- | --- | --- |
| **API Gateway (HTTP API)** | 1M requests/mo | ~$1.00 | HTTP API is ~70% cheaper than REST API ($1.00/M vs $3.50/M) |
| **Compute (ECS Fargate)** | 2 small tasks (0.25 vCPU, 0.5 GB RAM) for .NET API + Go Relay/Worker | ~$18.00 | Go relay/worker uses minimal RAM (~20 MB), allowing consolidation or tiny Fargate Spot tasks (~70% savings with Fargate Spot for workers) |
| **Amazon RDS (PostgreSQL)** | `db.t4g.micro` Single-AZ (20 GB gp3) | ~$13.00 | Graviton (`t4g`) gives better price/performance than `t3`; Multi-AZ doubles RDS cost (~$26/mo) and is enabled only for Prod |
| **Amazon SNS + SQS** | 1M publishes + 1M queue ops | ~$0.50 | First 1M SQS requests/mo are free; SNS is $0.50/1M |
| **CloudWatch Logs & Alarms** | 2 GB logs/mo + 2 alarms | ~$1.50 | Enforce 14-day log retention to avoid unbounded log storage costs |
| **VPC / Networking** | Public/Private without NAT Gateway (using VPC Endpoints or Fargate public IP w/ SG) | ~$0.00 | **Avoided NAT Gateway (~$32/mo + data processing)** for non-prod; use Gateway VPC Endpoint for S3 ($0) and Interface Endpoints only when required |
| **Total Estimated Cost** | **Dev/Staging Baseline** | **~$34 / month** | **~$65–$85 / month** with RDS Multi-AZ + 1 NAT Gateway for Prod |

## Key FinOps Trade-offs

1. **HTTP API vs. REST API:** Chose API Gateway HTTP API unless WAF/API-key usage plans are strictly required, saving ~70% on API Gateway costs.
2. **ECS Fargate Spot for Workers:** Because `PaymentWorker` is idempotent and backed by SQS, running it on **Fargate Spot** reduces worker compute cost by up to 70% with zero data loss on Spot interruption.
3. **NAT Gateway Avoidance in Non-Prod:** A single NAT Gateway costs ~$32.40/month before traffic charges. In non-prod, workloads can use VPC Endpoints or controlled egress; in Prod, Multi-AZ NAT Gateways are justified for private subnet isolation.
4. **Go for Relay & Worker:** Choosing Go for the always-on polling relay and queue worker keeps memory footprint under ~25 MB per container, avoiding JVM/.NET worker memory overhead when running multiple replicas.

## Alternatives Considered

- **Always-on Multi-AZ RDS + MSK + NAT Gateways in all environments:** Rejected for baseline/non-prod because fixed idle costs (~$220+/month) are disproportionate for low-to-medium traffic.
- **AWS Lambda + DynamoDB only:** Viable for bursty serverless workloads, but PostgreSQL + Fargate Spot was chosen to demonstrate relational Transactional Outbox + Go worker patterns.

## Consequences

- **Positive:** Clear, defensible cost model (~$34/mo baseline) suitable for portfolio demos and startup/scale-up budgets; explicit levers to scale up to Multi-AZ Prod.
- **Negative:** Single-AZ RDS in baseline is not fault-tolerant against AZ failure (acceptable for Dev/Staging, toggled via Terraform variable `enable_multi_az = true` for Prod).
