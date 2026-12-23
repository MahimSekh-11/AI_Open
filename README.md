# Tomato Live — Order Dispatch & Real-Time Tracking Backend

[![CI](https://github.com/MahimSekh-11/AI_Open/actions/workflows/ci.yml/badge.svg)](https://github.com/MahimSekh-11/AI_Open/actions/workflows/ci.yml)

A production-minded, concurrency-safe backend for high-throughput food delivery dispatch (**50,000+ orders/day**), **5-second rider GPS ingestion**, **real-time SSE & WebSocket tracking with live ETA**, **HMAC-SHA256 payment webhooks**, and **intent-aware tool-calling grounded AI support**.

Built with **FastAPI**, **SQLAlchemy 2.0 (Async)**, **PostgreSQL / SQLite WAL**, and **Redis GEO + Queue + Pub/Sub** (with a faithful in-memory fallback for zero-dependency local demos and CI).

## Live Deployment

| Resource | URL |
|---|---|
| **Judge Evaluation Console (130 pts) & Live Map** | https://tomato-live-api-5diu.onrender.com/ |
| **Interactive OpenAPI / Swagger Docs** | https://tomato-live-api-5diu.onrender.com/docs |
| **Health Probe** | https://tomato-live-api-5diu.onrender.com/health |
| **Public Ops Summary (Telemetry)** | https://tomato-live-api-5diu.onrender.com/api/ops/summary |
| **Live Surge Multiplier** | https://tomato-live-api-5diu.onrender.com/api/ops/surge |
| **Public GitHub Repository** | https://github.com/MahimSekh-11/AI_Open |

> On Render's free tier, the first request after idle sleep may take ~30–50 seconds to wake up. Open `/health` or `/` once before running automated tests.
> See **[ARCHITECTURE.md](ARCHITECTURE.md)** for full system & sequence diagrams, ER data model, Redis keyspace, constraints/indexes, engineering trade-offs, and scaling plan.

---

## Feature Status

| Area | Feature | Status | Verification |
|---|---|---|---|
| **M1** | Auth & roles (`customer`, `restaurant`, `rider`, `admin`), JWT, Pydantic v2 validation, unified error envelope | Done | Live + `test_auth_and_errors.py` |
| **M2** | Order state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + cancel rules) & `Idempotency-Key` | Done | Live + `test_orders_state_and_idempotency.py` |
| **M3** | High-frequency rider GPS pings (Redis GEO + TTL / fallback), nearest-rider queries, 60s silent offline detection, live SQL write-reduction telemetry | Done | Live + `test_locations_and_offline.py` |
| **M4** | Async queue-driven dispatch worker, 30s offer timeout & re-dispatch, atomic accept (zero double assignment / capacity breach), non-starving batch fallback | Done | Live + `test_dispatch_races.py` |
| **M5** | Live tracking via **SSE** (`GET /api/orders/:id/track`) & **WebSocket** (`WS /ws/orders/:id/track`) with updating ETA | Done | Live + `test_realtime_and_eta.py` |
| **M6** | Signed payment webhook (`X-Signature` HMAC-SHA256, raw body, replay window, amount check, idempotency, unpaid accept gate) | Done | Live + `test_payments_webhook.py` |
| **M7** | Intent-aware grounded AI support (`POST /api/support/ask`) via read-only tool calls + ops delay classifier (`GET /api/ops/delays`) | Done | Live + `test_ai_support.py` (all 6 delay classes + 6 distinct Q&As) |
| **Hooks** | `POST /api/eval/actors` (env-flagged), `GET /api/riders/:id/offers`, `POST /api/payments/webhook` (`whsec_aiopen_r2_test`), `/docs` | Done | Live + `pytest` |
| **G1** | Integration & race condition test suite (**18 tests**, incl. 100 riders × 300 orders stress test) + GitHub Actions CI | Done | `18 passed in 8.33s` |
| **G2** | Configurable load simulator (`scripts/simulate.py`, default 200 orders / 100 moving riders) | Done | Verified live (60/60 + 150/150, 0 errors) |
| **Bonus** | Route batching (2 compatible orders on 1 route with `batch_id`) | Done | Live + `test_bonus_features.py` |
| **Bonus** | Surge-aware pricing & dispatch scoring (`GET /api/ops/surge`) | Done | Live + `test_bonus_features.py` |
| **Bonus** | Sliding-window rate limiting (`X-RateLimit-*` headers, `429 RATE_LIMITED`) | Done | Live + `test_bonus_features.py` |
| **Bonus** | Interactive **130-pt Judge Evaluation Console & Live Map UI** at `/` (SSE feed, live telemetry strip, expandable JSON evidence & AI tool-call traces) | Done | Live at https://tomato-live-api-5diu.onrender.com/ |

---

## Architecture

```mermaid
flowchart LR
    C[Customer / Ops] -->|REST + Idempotency-Key| API[FastAPI Order API]
    R[Restaurant] -->|PLACED -> ACCEPTED -> READY| API
    D[Rider App] -->|POST location / 5s| API
    P[Payment Provider] -->|HMAC X-Signature Webhook| API

    API -->|Atomic CAS + Unique Indexes| DB[(PostgreSQL / SQLite WAL)]
    API -->|GEOADD + 60s TTL| REDIS[(Redis Hot Store)]
    API -->|RPUSH dispatch:queue| Q[(Async Dispatch Queue)]

    Q -->|BLPOP| W[Async Dispatch Workers + 30s Expiry Sweeper]
    W -->|GEOSEARCH nearest + Batching + Surge| REDIS
    W -->|Create PENDING offer| DB

    API -->|PUBLISH order:events:id| PUB[(Redis Pub/Sub)]
    W -->|PUBLISH dispatch.*| PUB
    PUB -->|SSE / WebSocket| RT[Realtime Gateway]
    RT -->|Live location + ETA| C

    C -->|POST /api/support/ask| AI[Grounded AI Support Agent]
    AI -->|Read-only tool calls| DB
    AI -->|Live rider telemetry| REDIS
```

---

## Key Features & Checklist Coverage

| Requirement | Implementation |
|---|---|
| **M1 Auth & Roles** | JWT Bearer auth for `customer`, `restaurant`, `rider`, `admin`; PBKDF2 password hashing; strict Pydantic v2 validation; one unified JSON error envelope (`error.code`, `error.message`, `error.details`, `error.request_id`). |
| **M2 Order State Machine & Idempotency** | Strict legal transitions (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus role-scoped cancellation rules) using atomic conditional SQL `UPDATE ... WHERE status=:expected`. `Idempotency-Key` enforced by DB `UNIQUE(customer_id, idempotency_key)` + payload SHA-256 hash (`409` if reused with a different body). |
| **M3 Rider Locations & Offline Detection** | Pipelined Redis `GEOADD` + metadata hash + `SET ... EX 60` heartbeat TTL. Any rider silent for **> 60 seconds** automatically drops out of nearest-rider queries and dispatch offers. DB persistence is throttled (`10s` per rider) so hot-path GPS pings never saturate SQL. |
| **M4 Async Queue Dispatch & Concurrency Safety** | `READY` only enqueues a job onto `dispatch:queue` — **never** dispatches inside the HTTP request. Workers offer to the nearest eligible rider with a **30s expiry timer**. Automatic sweeper expires timed-out offers and re-dispatches to the next nearest rider. |
| **M5 Live Tracking & Dynamic ETA** | Both **SSE** (`GET /api/orders/:id/track`) and **WebSocket** (`WS /ws/orders/:id/track`) streams emit an immediate `snapshot` followed by real-time `status.changed`, `payment.succeeded`, `dispatch.offered`, `dispatch.assigned`, and `rider.location` events with dynamic road-factor-adjusted ETA. |
| **M6 Signed Payment Webhook** | Verifies exact **raw body** HMAC-SHA256 signature (`X-Signature: t=<unix>,v1=<hex>`), rejects stale replays outside 300s window, validates order total match, processes event IDs idempotently, and blocks `PLACED → ACCEPTED` until `payment_status == "PAID"`. |
| **M7 Grounded AI Support & Delay Triage** | `POST /api/support/ask` executes explicit read-only tools (`get_order_status`, `get_rider_and_eta`, `get_dispatch_history`, `classify_delay_reason`) against live DB/GEO data. Never invents statuses or ETAs. Supports OpenAI tool-calling when `OPENAI_API_KEY` is set, and runs the exact same tool-calling pipeline deterministically when no API key is configured. |
| **Bonus: Route Batching** | Automatically batches up to 2 compatible orders sharing pickup proximity (`≤ 1.0 km`) and low extra route detour (`≤ 1.8 km`) to one rider with a shared `batch_id`. |
| **Bonus: Surge-Aware Assignment** | Live demand-to-supply ratio (`GET /api/ops/surge`) scales delivery fee (`1.0x–2.0x`), widens dispatch radius slightly, and prioritizes batching under peak demand. |
| **Bonus: Rate Limiting** | Sliding-window Redis/memory middleware with separate generous buckets for GPS pings, auth, and general API calls; emits `X-RateLimit-*` and `Retry-After` headers (`429 RATE_LIMITED`). |
| **Bonus: Live Demo Dashboard** | Dark-mode interactive Leaflet map served at `/` with one-click live order simulation, real-time SSE event feed, surge badge, and embedded grounded AI support chat. |

---

## Walkthrough Deep-Dive (3 Key Questions)

### 1. How do you prevent double assignment?
Defense-in-depth across **4 independent layers**:
1. **Per-order dispatch lock** (`SET lock:dispatch:{order_id} token NX PX 4000` with Lua compare-and-delete) prevents multiple dispatch workers from creating overlapping offers for the same order.
2. **Atomic order claim (Compare-And-Swap)** inside `accept_offer`:
   ```sql
   UPDATE orders
      SET rider_id = :rider_id, assigned_at = :now
    WHERE id = :order_id AND rider_id IS NULL AND status = 'READY'
   ```
   If `rowcount != 1`, the accept immediately returns `409 ORDER_ALREADY_ASSIGNED`.
3. **Atomic rider capacity guard** in the same transaction:
   ```sql
   UPDATE riders
      SET active_load = active_load + 1
    WHERE id = :rider_id AND active_load < capacity
   ```
   If `rowcount != 1`, the order claim is rolled back atomically and `409 RIDER_AT_CAPACITY` is returned.
4. **Database-engine constraints**: partial unique index `uq_accepted_offer_per_order` (`UNIQUE(order_id) WHERE status = 'ACCEPTED'`) and `CHECK(active_load >= 0 AND active_load <= capacity)` guarantee invariants even if every application lock failed.

### 2. What happens when a rider accepts after the 30-second timeout?
- `accept_offer` explicitly checks **`expires_at <= now` inside the DB transaction** *before* claiming the order — so even if the background sweeper hasn't ticked yet, a late acceptance is strictly rejected with **`409 Conflict` (`OFFER_EXPIRED`)**.
- The offer is atomically transitioned to `EXPIRED`, the event is logged to `order_events`, and the order is immediately re-enqueued onto `dispatch:queue` so the **next nearest available rider** (excluding the timed-out rider in that wave) gets the offer.

### 3. How do location writes scale?
- Every rider sends 1 ping every 5 seconds (e.g., 10,000 active riders = ~2,000 writes/sec).
- **Hot path never hits SQL on every ping**: `POST /api/riders/:id/location` performs a single pipelined Redis round-trip (`GEOADD` + `SET meta` + `SET alive EX 60`), giving **O(log N)** writes and **O(log N + M)** radius queries (`GEOSEARCH ... SORT ASC`).
- **Offline detection is O(1)** via Redis key expiration (`TTL = 60s`) — no periodic table scan required.
- **Cold path SQL persistence is throttled** (`LOCATION_DB_FLUSH_INTERVAL_SECONDS=10`) to slash relational write IOPS while preserving route history and fallback coordinates.
- To scale horizontally past 100k+ pings/sec: shard `riders:geo` by H3/geohash city cell, run stateless API replicas behind a load balancer, and keep pub/sub fan-out on Redis Cluster/Streams.

---

## API Reference

Interactive OpenAPI documentation is served at **`/docs`** (ReDoc at `/redoc`, JSON schema at `/openapi.json`).

### Core Endpoints
| Method | Path | Auth / Role | Purpose |
|---|---|---|---|
| `GET` | `/health`, `/ready` | Public | Health & readiness probes |
| `POST` | `/api/auth/register` | Public | Register `customer`, `restaurant`, `rider`, or `admin` |
| `POST` | `/api/auth/login` | Public | Obtain JWT Bearer token |
| `GET` | `/api/auth/me` | Any | Current actor profile |
| `POST` | `/api/orders` | `customer`, `admin` | Create order (supports `Idempotency-Key` header) |
| `GET` | `/api/orders` | Any (scoped) | List orders scoped by actor role |
| `GET` | `/api/orders/:id` | Owner / Assigned / Admin | Order details (`id`, `status`, `total`, ETA, rider location, timeline) |
| `POST` | `/api/orders/:id/status` | State-machine role | Transition order status (`READY` enqueues async dispatch) |
| `GET` | `/api/orders/:id/track` | Owner / Assigned / Admin | **SSE** live tracking stream (`Authorization` header or `?token=<jwt>`) |
| `WS` | `/ws/orders/:id/track?token=<jwt>` | Owner / Assigned / Admin | **WebSocket** live tracking stream |
| `POST` | `/api/riders/:id/location` | That `rider`, `admin` | Ingest GPS ping (`lat`, `lng`, optional `heading`, `speed_mps`) |
| `GET` | `/api/riders/nearby` | `restaurant`, `admin` | Query online riders within radius sorted nearest-first |
| `GET` | `/api/riders/:id/offers` | That `rider`, `admin` | Pending non-expired offers: `{"offers": [{"offer_id", "order_id", ...}]}` |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | That `rider`, `admin` | Atomically accept offer |
| `POST` | `/api/riders/:id/offers/:offerId/decline` | That `rider`, `admin` | Decline offer and immediately re-dispatch |
| `POST` | `/api/payments/webhook` | HMAC `X-Signature` | Process signed `payment.succeeded` / `payment.failed` events |
| `POST` | `/api/support/ask` | Owner / Assigned / Admin | Grounded AI support + ops delay classification |
| `GET` | `/api/ops/surge` | Public | Live city surge multiplier & demand/supply ratio |
| `GET` | `/api/ops/metrics` | `admin` | Dispatch latency p50/p95/p99, batching, queue depth |
| `GET` | `/api/ops/delays` | `admin` | Delay classification breakdown across active orders |
| `GET` | `/api/ops/integrity` | `admin` | Live DB invariant audit (double assignments & capacity) |
| `POST` | `/api/eval/actors` | `ENABLE_EVAL_HOOKS=true` | Automated evaluation actor bootstrap hook |

### Realtime Event Format (SSE & WebSocket)
Both `GET /api/orders/:id/track` and `WS /ws/orders/:id/track?token=<jwt>` emit identical JSON envelopes:
```json
{
  "event": "rider.location",
  "order_id": "ord_...",
  "timestamp": "2026-12-22T06:20:00Z",
  "data": {
    "rider_id": "rid_...",
    "lat": 12.9752,
    "lng": 77.6011,
    "eta": {
      "eta_seconds": 310,
      "eta_minutes": 5.2,
      "distance_remaining_km": 1.48,
      "estimated_arrival_at": "2026-12-22T06:25:10Z",
      "phase": "in_transit"
    }
  }
}
```
Event types: `snapshot`, `status.changed`, `payment.succeeded`, `dispatch.offered`, `dispatch.assigned`, `dispatch.expired`, `dispatch.declined`, `rider.location`, `keepalive`.

---

## Quick Start (Local)

### Option A: Zero-Dependency Local Run (Fastest — SQLite WAL + In-Memory Store)
```bash
# 1. Create virtualenv & install dependencies
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

pip install -r requirements.txt

# 2. Configure required environment variables
cp .env.example .env   # On Windows: Copy-Item .env.example .env
# (Set REDIS_URL= empty if you don't run local Redis; defaults to memory fallback automatically!)

# 3. Start the API server
# Windows PowerShell:
$env:ENABLE_EVAL_HOOKS="true"; $env:PAYMENT_WEBHOOK_SECRET="whsec_aiopen_r2_test"; uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
# macOS / Linux:
# ENABLE_EVAL_HOOKS=true PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```
Open:
- Live Map Dashboard: **http://localhost:8000/**
- Interactive OpenAPI Docs: **http://localhost:8000/docs**
- Health Check: **http://localhost:8000/health**

### Option B: With Local Redis (Full Redis GEO + Queue + Pub/Sub)
Start `redis-server` in one terminal, then run uvicorn with `REDIS_URL=redis://localhost:6379/0`. `/health` will report `"store_backend": "redis"`.

### Option C: Full Stack with Docker Compose (PostgreSQL 16 + Redis 7 + API)
```bash
docker compose up --build
```

---

## Running Tests & Simulator

### Integration & Concurrency Race Tests (G1)
```bash
pytest -v
```
Includes:
- Auth, RBAC, validation, unified error format, `/api/eval/actors` contract
- Strict state machine + unpaid acceptance gate + parallel `Idempotency-Key` race
- Geospatial nearest-rider ordering + 60s silent offline detection
- Accept-after-30s-timeout rejection (`409 OFFER_EXPIRED`) & automatic re-dispatch
- 10-rider simultaneous accept race (**exactly 1 winner**)
- Capacity bound under parallel accepts (**never exceeds `capacity`**)
- **100 riders × 300 orders** concurrent stress test (**zero double assignments, zero capacity violations**)
- HMAC-SHA256 webhook signature, tampered body, replay window, amount mismatch, duplicate idempotency
- Realtime pub/sub & ETA updates
- Grounded AI support tool calls & delay classification
- Bonus: Route batching, Surge multiplier, Sliding-window rate limiting (`429`)

### Load Simulator (G2)
Run against the live deployment or local server:
```bash
# Against live Render deployment (200 orders, 100 moving riders)
python scripts/simulate.py --base-url https://tomato-live-api-5diu.onrender.com --orders 200 --riders 100

# Full evaluation scale locally (300 orders, 100 riders in 2 minutes)
python scripts/simulate.py --base-url http://127.0.0.1:8000 --orders 300 --riders 100 --duration 120
```

---

## Cloud Deployment (Render / Railway / Fly.io)

A ready-to-deploy `render.yaml` blueprint and `Dockerfile` are included.

Required environment variables on your deployment:
```env
ENABLE_EVAL_HOOKS=true
PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test
JWT_SECRET=<strong-random-secret>
```
Optional for production scale:
```env
DATABASE_URL=postgresql+asyncpg://<user>:<pass>@<host>:5432/<db>
REDIS_URL=redis://<host>:6379/0
OPENAI_API_KEY=<optional-for-llm-tool-calling>
```

---

## Environment Variables (`.env.example`)

Copy [`.env.example`](.env.example) to `.env` for local runs. No real secrets are committed to the repository.

| Variable | Default / Example | Required | Notes |
|---|---|---|---|
| `DATABASE_URL` | `sqlite+aiosqlite:///./tomato_live.db` | Yes | Use `postgresql+asyncpg://...` in production |
| `REDIS_URL` | `redis://localhost:6379/0` | No | Leave empty for built-in in-memory fallback |
| `JWT_SECRET` | `change-me-...` | Yes | Auto-generated on Render via `render.yaml` |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | Yes | Required test secret for HMAC webhook verification |
| `ENABLE_EVAL_HOOKS` | `true` (on eval/test) | Yes (eval) | Enables `POST /api/eval/actors` |
| `OFFER_TTL_SECONDS` | `30` | No | Offer acceptance timeout before re-dispatch |
| `RIDER_OFFLINE_SECONDS` | `60` | No | Silence threshold for marking a rider offline |
| `ENABLE_BATCHING` | `true` | No | Enables 2-order route batching |
| `ENABLE_SURGE` | `true` | No | Enables dynamic surge pricing & scoring |
| `ENABLE_RATE_LIMIT` | `true` | No | Enables sliding-window rate limiter |
| `OPENAI_API_KEY` | *(empty)* | No | Optional; zero-key deterministic tool-calling works without it |

---

## Test Logins & Actor Bootstrapping

No hardcoded production accounts are shipped in the database. Use either option below to obtain JWT tokens immediately:

### Option 1: Instant Bulk Actors (Eval Hook — enabled on live deployment)
```bash
curl -X POST https://tomato-live-api-5diu.onrender.com/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```
Returns ready-to-use `id`, `token` (JWT), and `capacity` for every actor. *(Use `http://127.0.0.1:8000` when testing locally.)*

### Option 2: Standard Register & Login (`/api/auth/register` → `/api/auth/login`)
Create one test account per role (password min length: 6):

| Role | Example Email | Example Password | Extra Fields |
|---|---|---|---|
| `admin` | `admin@tomato.test` | `TestPass123!` | `name` |
| `customer` | `customer@tomato.test` | `TestPass123!` | `name` |
| `restaurant` | `kitchen@tomato.test` | `TestPass123!` | `name`, `restaurant_name`, `lat`, `lng` |
| `rider` | `rider@tomato.test` | `TestPass123!` | `name`, `rider_capacity` (default `2`) |

```bash
# Register admin (example)
curl -X POST https://tomato-live-api-5diu.onrender.com/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"admin@tomato.test","password":"TestPass123!","name":"Ops Admin","role":"admin"}'

# Log in with any registered account
curl -X POST https://tomato-live-api-5diu.onrender.com/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"admin@tomato.test","password":"TestPass123!"}'
```

---

## AI Usage Log

| Phase | Tool / Assistant | What Was Assisted | How It Was Verified |
|---|---|---|---|
| Architecture & scaffolding | Antigravity AI coding assistant | Designed FastAPI modular monolith, SQLAlchemy ORM models, partial unique indexes, Redis GEO/Queue/PubSub adapter, and `ARCHITECTURE.md` | Reviewed route schema, DB constraints, and state transitions manually |
| Core backend & bonus features | Antigravity AI coding assistant | Implemented M1–M7 APIs, async dispatch engine, atomic accept CAS logic, SSE/WebSocket gateways, HMAC webhook verification, route batching, surge pricing, rate limiting, and the 130-pt Judge Evaluation Console & Live Map UI | Verified via `pytest -v` (`18/18` passing), live end-to-end HTTP/SSE/WS checks (`11/11` passing), and interactive live dashboard checks |
| Bug discovery & hardening | Antigravity AI coding assistant | Identified and fixed FK flush ordering (`eval_hooks.py`, `orders.py`), nested DB session pool deadlock (`dispatch.py`), Redis 3.0.504 compatibility (`store.py`), Render `sqlalchemy[asyncio]`/`greenlet` install (`requirements.txt`), CI `pythonpath` (`pyproject.toml`, `ci.yml`), surge cache (`surge.py`), non-starving batch fallback (`dispatch.py`), intent-aware AI answers for `DELIVERED`/multi-intent queries (`ai_support.py`), and simulator proxy handling (`simulate.py`) | Re-ran live server + real Redis benchmark (`60/60` delivered, `0` errors), 100-rider/150-order HTTP concurrency run (`150/150` delivered, `0` errors), JS syntax check, and full `pytest` suite (`18 passed in 8.33s`) |
| Runtime AI support feature | App-level (`app/services/ai_support.py`) | Optional OpenAI tool-calling integration with strict grounding guardrail and zero-key intent-aware deterministic tool-calling fallback | Tested against `PLACED` (unpaid), `ACCEPTED` (prep delay), `READY` (no riders / offer timeout), `PICKED_UP` (rider offline), and `DELIVERED` (6 distinct questions) with `tool_calls` trace assertions |
