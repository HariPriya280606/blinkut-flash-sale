# Blinkut Flash Sale — Cloud Deployment Architecture (Free Hosting)

This document describes the production-style **free-tier cloud deployment** architecture, service-to-service communication flow, data layer choices, and realistic free-tier limitations. For local Docker Compose development, see [README.md](README.md).

---

## 1. Deployment Topology

```mermaid
flowchart TB
  User["Browser / Client"] --> Vercel["Vercel (Free)<br/>React + Vite Frontend<br/>VITE_API_BASE_URL"]

  Vercel -->|"HTTPS + JWT / CORS"| GW["Render Docker (Free)<br/>api-gateway<br/>Health: /health"]

  GW -->|"HTTPS + x-internal-api-key"| Cat["Render Docker (Free)<br/>catalog-service"]
  GW -->|"HTTPS + x-internal-api-key"| Inv["Render Docker (Free)<br/>inventory-service"]
  GW -->|"HTTPS + x-internal-api-key"| Chk["Render Docker (Free)<br/>checkout-service"]
  GW -->|"HTTPS (HMAC-SHA256 verified)"| Chk
  GW -->|"HTTPS + x-internal-api-key"| Notif["Render Docker (Free)<br/>notification-worker"]
  GW -->|"HTTPS"| AIOps["Render Docker (Free)<br/>ai-ops"]

  Chk -->|"HTTPS charge/refund"| Pay["Render Docker (Free)<br/>payment-service"]
  Chk -->|"HTTPS confirm/release"| Inv
  Chk -->|"HTTPS price lookup"| Cat
  Pay -->|"HTTPS signed webhook<br/>X-Signature: t=...,v1=..."| GW

  Cat --> Neon[("Neon PostgreSQL (Free)<br/>TLS/SSL · Isolated Schemas")]
  Inv --> Neon
  Chk --> Neon
  Pay --> Neon
  Notif --> Neon

  GW --> Upstash[("Upstash Redis (Free)<br/>rediss:// TLS<br/>Cache · Rate Limit · Waiting Room")]
  Cat --> Upstash

  Inv -.->|"Outbox (SASL/SSL)"| Broker[("Redpanda Cloud Serverless<br/>(or Kafka-compatible broker)")]
  Chk -.->|"Outbox (SASL/SSL)"| Broker
  Pay -.->|"Outbox (SASL/SSL)"| Broker
  Broker -.-> Cat
  Broker -.-> Chk
  Broker -.-> Notif

  AIOps -->|"Direct /metrics scrape<br/>(or Prometheus/Grafana Cloud)"| GW
  AIOps --> Inv
  AIOps --> Chk
  AIOps --> Pay
  AIOps --> Cat
  AIOps --> Notif
```

---

## 2. Hosting Providers (Free Tier Mapping)

| Component | Local (`docker-compose.yml`) | Free Cloud Deployment | Key Env Vars |
|---|---|---|---|
| Frontend (React + Vite) | Nginx container (`:8080`) | **Vercel** (`frontend/`, `frontend/vercel.json`) | `VITE_API_BASE_URL` |
| Backend Services (7×) | Docker Compose (`:3000–3006`) | **Render** Web Services (`render.yaml`, `dockerContext: .`) | `PORT` (auto-injected), `INTERNAL_API_KEY` |
| PostgreSQL 16 | `postgres:16-alpine` | **Neon** (Free tier, TLS/SSL required) | `DATABASE_URL`, `PG_SSL=true`, `PG_POOL_MAX=5` |
| Redis 7 | `redis:7-alpine` | **Upstash Redis** (Free tier, `rediss://` TLS) | `REDIS_URL` |
| Message Broker | `redpanda` container | **Redpanda Cloud Serverless** (Free trial credits, SASL/SSL) | `KAFKA_ENABLED`, `KAFKA_BROKERS`, `KAFKA_SSL`, `KAFKA_SASL_*` |
| Monitoring & Logs | Prometheus + Grafana containers | **Direct `/metrics` scraping in `ai-ops`** (`GET /api/aiops/metrics`) + Render Log Stream; optional **Grafana Cloud Free** | `PROMETHEUS_URL` (optional) |

### Why not Aiven Kafka or Upstash Kafka?
- **Upstash Kafka** was officially **shut down on March 11, 2025** (Upstash pivoted to QStash/Workflow, which is HTTP-based rather than Kafka-wire-compatible).
- **Aiven for Apache Kafka Free Tier** is scheduled for **retirement on January 16, 2027**.
- **CloudKarafka** phased out its free Developer Duck tier.
- **Recommended path for Blinkut**:
  - **Live demo / evaluation**: Use **Redpanda Cloud Serverless** (free trial credits, native Kafka API, zero code changes thanks to SASL/SSL support in `shared/src/kafka.js`).
  - **Temporary fallback without an active broker**: Set `KAFKA_ENABLED=false` on the Render services. Atomic reservations, zero-oversell locks, checkout Saga, signed HTTPS payment webhooks, and idempotency **all continue working**; domain events stay safely queued as `PENDING` rows in each service's PostgreSQL `outbox_events` table until a broker is attached again.
  - **Permanent free-forever Kafka option**: Self-host single-node Redpanda on an **Oracle Cloud Always Free** ARM VM (requires card verification) or migrate async events to **Upstash QStash** (requires replacing Kafka producer/consumer transport).

---

## 3. Service Communication Flow

1. **Browse Catalog (Read Path)**  
   `Browser (Vercel)` → `GET /api/stores/:storeId/products` → `api-gateway` → `catalog-service` → `Upstash Redis` (fresh/stale cache) → `Neon PostgreSQL` (`catalog.store_product_read_model`). Never blocks on `inventory-service`.
2. **Reserve Stock (Zero-Oversell Write Path)**  
   `Browser` → `POST /api/cart/reserve` (JWT) → `api-gateway` (rate limit + waiting room + backpressure via `Upstash Redis`) → `inventory-service` → Atomic conditional `UPDATE` in `Neon PostgreSQL` + `InventoryReserved` written to `inventory.outbox_events` in the **same transaction**.
3. **Checkout & Payment Saga**  
   `Browser` → `POST /api/checkout` (JWT + `Idempotency-Key`) → `api-gateway` → `checkout-service`:
   - Claims `(user_id, Idempotency-Key)` in `checkout.idempotency_keys`.
   - Validates reservation via `inventory-service` (`GET /internal/reservations/:id`).
   - Fetches authoritative price via `catalog-service` (`GET /products/:productId`).
   - Persists `OrderCreated` + `PaymentRequested` + `checkout.orders` + `checkout.saga_state` in one transaction.
   - Calls `payment-service` (`POST /internal/payments/charge`).
4. **Signed Payment Webhook (Confirmation / Compensation)**  
   `payment-service` → `POST <API_GATEWAY_URL>/api/payments/webhook` with `X-Signature: t=<unix>,v1=<hex HMAC-SHA256>` → `api-gateway` verifies `<t>.<rawBody>` → records audit in `payment-service` → forwards to `checkout-service` (`/internal/webhooks/payment`):
   - `PaymentSucceeded` → `inventory-service` confirm (`ACTIVE → CONFIRMED` or atomic `CONFIRMED_LATE`; `409` triggers refund compensation).
   - `PaymentFailed` → `inventory-service` release (`ACTIVE → RELEASED`) → order `CANCELLED`.
5. **Event-Driven Updates (Outbox → Broker → Consumers)**  
   Background publishers poll `outbox_events` using `FOR UPDATE SKIP LOCKED` and emit to Redpanda (`inventory.events`, `orders.events`, `payments.events`). Idempotent consumers update Catalog CQRS read model, backstop Checkout Saga outcomes, and persist Notifications.
6. **Observability & AI Ops**  
   - Every service exposes `/health`, `/ready`, and Prometheus-format `/metrics`.
   - On Render (ephemeral containers, no shared `/var/log/blinkut` volume), `ai-ops` automatically falls back from `PROMETHEUS_URL` to **live direct scraping** of each service's `/metrics` endpoint (`GET /api/aiops/metrics`), plus live `/health`, `/internal/audit/oversell`, and `/internal/outbox/status` checks.

---

## 4. Security Boundaries

- **All secrets** (`DATABASE_URL`, `REDIS_URL`, `JWT_SECRET`, `INTERNAL_API_KEY`, `PAYMENT_WEBHOOK_SECRET`, `KAFKA_SASL_*`) are injected solely via Render/Vercel environment variables — never committed to Git.
- **Internal service routes** (`/internal/*`) require the shared `x-internal-api-key` header matching `INTERNAL_API_KEY`.
- **Evaluation endpoint** (`POST /api/eval/setup`) is strictly disabled (`ENABLE_EVAL_ENDPOINTS=false` → HTTP `404`) in `render.yaml`.
- **TLS everywhere**: Neon (`PG_SSL=true`), Upstash (`rediss://`), Redpanda Cloud (`KAFKA_SSL=true` + SASL), and HTTPS between Vercel and Render services.
- **CORS**: Configurable via `CORS_ORIGIN` on `api-gateway` (set to your exact Vercel domain after frontend deploy).

---

## 5. Free-Tier Limitations & Operational Notes

| Constraint | Impact | Mitigation in This Repo |
|---|---|---|
| Render Free instance hours (750 hrs/month **shared** across all services) | 7 always-on services burn 750 hrs in ~4.5 days | Allow idle spin-down (15 min) rather than running keep-alive pingers; wake services before a demo |
| Render cold starts (~30–60s) | First request after sleep can time out | `DOWNSTREAM_TIMEOUT_MS=45000` and `PAYMENT_WEBHOOK_TIMEOUT_MS=30000` in `render.yaml` |
| Render RAM (512 MB / 0.1 CPU) | Heavy load testing (3,000 RPS) will throttle on free tier | Use local Docker Compose for 3,000 RPS k6 benchmarks; use cloud deployment for functional/architecture demos |
| Neon free connection limit & scale-to-zero | Too many pooled connections across 6 services | `PG_POOL_MAX=5` on all Render services (`30` total max connections) |
| Upstash Redis free command quota (500k/mo) | Aggressive polling could exhaust quota | Cache TTLs default to 30s fresh / 300s stale; avoid background Redis ping loops |
| Render ephemeral filesystem | Services cannot share `/var/log/blinkut` JSONL files | Structured JSON logs go to stdout (visible in Render Logs); `ai-ops` scrapes live `/metrics` directly |
| No free managed Prometheus/Grafana on Render | Separate containers waste free hours & lose TSDB data | Direct `/metrics` scrape summary in `ai-ops` (`GET /api/aiops/metrics`); optional Grafana Cloud Free |
