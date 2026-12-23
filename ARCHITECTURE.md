# Tomato Live — Architecture & Design

This document describes the system architecture, data model, concurrency invariants, key engineering trade-offs, and scaling strategy for **Tomato Live**.

---

## 1. System Architecture

Tomato Live is structured as a **modular monolith** in FastAPI with four clearly separated logical subsystems:

1. **Order & API Layer** (`app/api/`, `app/state_machine.py`, `app/security.py`) — REST endpoints, JWT RBAC (`customer`, `restaurant`, `rider`, `admin`), Pydantic v2 validation, unified error envelope, idempotency enforcement, and HMAC-SHA256 payment webhook verification.
2. **Async Dispatch Engine** (`app/services/dispatch.py`, `app/services/surge.py`) — Background worker pool consuming jobs from an async queue (`dispatch:queue`), plus a periodic sweeper handling 30-second offer expiration and unassigned `READY` order recovery. Dispatch **never** runs inside the HTTP request handler.
3. **Rider Location & Hot State Store** (`app/services/store.py`, `app/services/geo.py`) — Pipelined Redis layer for O(log N) geospatial writes/queries, O(1) TTL-based 60-second offline detection, dispatch queue, per-order distributed locking, pub/sub fan-out, and sliding-window rate limiting (with automatic Redis version detection and an in-memory fallback when Redis is absent).
4. **Realtime Gateway & Grounded AI Support** (`app/api/orders.py`, `app/api/ws.py`, `app/services/realtime.py`, `app/services/ai_support.py`) — Dual SSE + WebSocket live tracking streams with dynamic ETA updates, plus a read-only tool-calling AI support agent and ops delay classifier.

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
    W -->|GEOSEARCH / GEORADIUS + Batching + Surge| REDIS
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

## 2. Async Dispatch & Concurrency Sequence

```mermaid
sequenceDiagram
    participant Rest as Restaurant
    participant API as Order API
    participant Q as dispatch:queue
    participant Worker as Dispatch Worker
    participant Geo as Redis GEO
    participant DB as SQL DB
    participant R1 as Nearest Rider
    participant R2 as Next Rider
    participant Cust as Customer (SSE/WS)

    Rest->>API: POST /api/orders/:id/status {READY}
    API->>DB: UPDATE orders SET status='READY' WHERE status='ACCEPTED'
    API->>Q: RPUSH {order_id, reason: 'order_ready'}
    API-->>Rest: 200 OK (returns immediately)

    Worker->>Q: BLPOP job
    Worker->>Geo: Find online riders (TTL <= 60s) sorted nearest-first
    Worker->>DB: INSERT dispatch_offer (PENDING, expires_at = now + 30s)
    Worker-->>Cust: publish dispatch.offered

    alt Rider accepts AFTER 30s timeout
        R1->>API: POST /offers/:offerId/accept
        API->>DB: expires_at <= now -> mark EXPIRED
        API->>Q: RPUSH {order_id, reason: 'offer_failed_retry'}
        API-->>R1: 409 OFFER_EXPIRED
        Worker->>DB: INSERT dispatch_offer for R2 (excludes R1)
    else Concurrent race: R1 & R2 accept simultaneously
        R1->>API: POST /offers/:id/accept
        R2->>API: POST /offers/:id/accept
        API->>DB: UPDATE orders SET rider_id=? WHERE rider_id IS NULL AND status='READY'
        API->>DB: UPDATE riders SET active_load=active_load+1 WHERE active_load < capacity
        Note over DB: Partial UNIQUE INDEX uq_accepted_offer_per_order enforces single winner
        API-->>R1: 200 OK (winner)
        API-->>R2: 409 ORDER_ALREADY_ASSIGNED
        API-->>Cust: publish dispatch.assigned + live ETA
    end
```

---

## 3. Data Model

### Relational Schema (PostgreSQL & SQLite WAL)

```mermaid
erDiagram
    users ||--o| restaurants : owns
    users ||--o| riders : operates
    users ||--o{ orders : places
    restaurants ||--o{ orders : fulfills
    riders ||--o{ orders : delivers
    orders ||--o{ order_events : logs
    orders ||--o{ dispatch_offers : receives
    riders ||--o{ dispatch_offers : offered
    riders ||--o{ rider_location_history : records

    users {
        string id PK
        string email UK
        string name
        string password_hash
        string role
        datetime created_at
    }
    restaurants {
        string id PK
        string owner_user_id FK_UK
        string name
        float lat
        float lng
        float avg_prep_minutes
        bool is_open
    }
    riders {
        string id PK
        string user_id FK_UK
        string name
        int capacity "CHECK >= 1"
        int active_load "CHECK 0..capacity"
        bool is_active
        float last_lat
        float last_lng
        float last_speed_mps
        datetime last_ping_at
    }
    orders {
        string id PK
        string customer_id FK
        string restaurant_id FK
        string rider_id FK_nullable
        string idempotency_key
        string idempotency_hash
        string status
        string payment_status
        string payment_ref
        json items
        float subtotal
        float delivery_fee
        float surge_multiplier
        float total
        float pickup_lat
        float pickup_lng
        float dropoff_lat
        float dropoff_lng
        string batch_id
        int eta_seconds
        string delay_reason
        int dispatch_attempts
    }
    dispatch_offers {
        string id PK
        string order_id FK
        string rider_id FK
        string status
        int attempt_number
        float distance_km
        float score
        string batch_order_id
        float surge_multiplier
        datetime expires_at
        datetime responded_at
    }
    order_events {
        string id PK
        string order_id FK
        string event_type
        string from_status
        string to_status
        string actor_id
        string actor_role
        json payload
        datetime created_at
    }
    payment_webhook_events {
        string event_id PK
        string event_type
        string order_id
        float amount
        string payload_hash
        string processed_status
        datetime received_at
    }
    rider_location_history {
        string id PK
        string rider_id FK
        float lat
        float lng
        float speed_mps
        float heading
        datetime recorded_at
    }
```

### Critical Integrity Constraints & Indexes
| Table | Constraint / Index | Purpose |
|---|---|---|
| `orders` | `UNIQUE(customer_id, idempotency_key)` | Prevents duplicate orders under sequential or concurrent retries |
| `orders` | `INDEX(status, rider_id)` | Fast lookup for unassigned `READY` orders and active rider deliveries |
| `dispatch_offers` | `UNIQUE(order_id) WHERE status = 'ACCEPTED'` | **DB-engine guarantee:** never two accepted riders for one order |
| `dispatch_offers` | `UNIQUE(order_id, rider_id) WHERE status = 'PENDING'` | Prevents duplicate pending offers to the same rider for one order |
| `dispatch_offers` | `INDEX(status, expires_at)` | Fast 30s timeout sweeper queries |
| `riders` | `CHECK(active_load >= 0 AND active_load <= capacity)` | **DB-engine guarantee:** never exceed rider carrying capacity |
| `payment_webhook_events` | `PRIMARY KEY(event_id)` | Idempotent webhook processing even under concurrent replay bursts |
| `order_events` | `INDEX(order_id, created_at)` | Chronological audit timeline and AI support grounding |

### Redis Hot Keyspace
| Key / Channel | Type | TTL | Purpose |
|---|---|---|---|
| `riders:geo` | Sorted Set (GEO) | Persistent | Spatial index for `GEOADD` / `GEOSEARCH` / `GEORADIUS` (Redis 3.2+) |
| `riders:index` | Set | Persistent | Fallback member index on legacy Redis `< 3.2` |
| `rider:meta:{rider_id}` | String (JSON) | `max(300, 5*offline_s)` | Latest lat, lng, heading, speed, timestamp |
| `rider:alive:{rider_id}` | String (unix ts) | **`60s`** | O(1) automatic offline detection when rider stops pinging |
| `dispatch:queue` | List | Persistent | Async FIFO dispatch job queue (`RPUSH` / `BLPOP`) |
| `lock:dispatch:{order_id}` | String (token) | `4000ms` | Distributed per-order dispatch lock (`SET NX PX` + Lua unlock) |
| `order:events:{order_id}` | Pub/Sub Channel | N/A | Multi-instance realtime fan-out to SSE & WebSocket clients |
| `ratelimit:{bucket}` | Sorted Set | `65s` | Sliding-window rate limiter buckets |

---

## 4. Key Engineering Trade-offs

| Decision | Choice Made | Trade-off & Rationale |
|---|---|---|
| **Deployment topology** | Modular monolith (one deployable) | Keeps deployment simple and latency low for hackathon/eval scale while maintaining clean module boundaries (`api/`, `services/`, `state_machine.py`) so workers and realtime gateway can be split into separate services later without rewriting domain logic. |
| **Database portability** | SQLAlchemy 2.0 Async supporting **PostgreSQL + SQLite WAL** | PostgreSQL (`asyncpg`) provides true MVCC concurrency for production and `300 orders / 2 min` bursts; SQLite WAL enables zero-dependency local dev, CI, and instant demos using the exact same ORM models and partial unique indexes. Trade-off: SQLite serializes writes through one lock (~30 mixed req/s on Windows), whereas Postgres scales writes horizontally. |
| **Location storage** | **Redis GEO + TTL** with throttled SQL history flush (`10s`) | Avoids hammering SQL on every 5-second GPS ping (10k riders = 2,000 writes/sec). Trade-off: sub-10s intermediate coordinates live only in hot memory/Redis, which is ideal for live dispatch while keeping durable snapshots in `rider_location_history`. |
| **Dispatch execution** | **Queue + worker pool + 1s sweeper** (never inside HTTP handler) | Decouples restaurant `READY` response latency from rider search latency, supports retries when no rider is available, and scales worker count independently. Trade-off: slight async handoff delay (~100–500ms) vs immediate inline offer creation. |
| **Double-assignment safety** | 4-layer defense (Redis lock + atomic CAS + capacity guard + partial unique index) | Slightly more SQL statements per accept, but mathematically prevents double assignment and capacity breaches even under network partitions, duplicate queue deliveries, or parallel client races. |
| **Realtime protocol** | **Both SSE and WebSocket** backed by shared Pub/Sub | SSE (`GET /api/orders/:id/track`) is simplest for one-way customer tracking over standard HTTP/proxies and supports `?token=` for browser `EventSource`; WebSocket (`WS /ws/orders/:id/track`) supports bidirectional ping/pong clients. |
| **Payment verification** | Raw-body HMAC-SHA256 + 300s timestamp window + `event_id` PK | Slightly stricter than plain secret comparison, but blocks forged payloads, body tampering, and stale replay attacks. Order stays `PLACED` after payment until restaurant explicitly accepts (`PLACED → ACCEPTED`). |
| **Surge calculation** | 1.5s TTL cache on hot write paths; live query on `GET /api/ops/surge` | Trades up to 1.5s staleness during peak bursts to eliminate repeated full-table rider scans while holding write locks. |
| **AI support grounding** | Explicit read-only tool registry + OpenAI tool-calling + zero-key deterministic fallback | Never hallucinates an order status or ETA even if LLM APIs are unavailable or no API key is configured. Trade-off: deterministic phrasing is concise and templated when no LLM key is provided, while returning identical verified facts and `tool_calls` traces. |
| **Redis compatibility** | Runtime version probe (`GEOSEARCH` ≥ 6.2, `GEORADIUS` ≥ 3.2, fallback `< 3.2`, integer `BLPOP` timeout) | Adds ~10 lines in `connect()`, ensuring the server works identically on Redis 7 (Linux/Docker/Cloud) and older Redis 3.0 binaries (Windows). |

---

## 5. Scaling Path (50k → 1M Orders/Day)

1. **Horizontal API & Gateway**: Run stateless FastAPI replicas behind a load balancer; Redis Pub/Sub fans out SSE/WS events across all replicas.
2. **Spatial Sharding**: Partition `riders:geo` by H3 resolution-7 / geohash-5 city cells so nearest-rider queries stay bounded regardless of fleet size.
3. **Dispatch Partitioning**: Replace single `dispatch:queue` list with sharded Redis Streams (`XADD`/`XREADGROUP`) or Kafka partitioned by city zone with consumer dead-letter queues.
4. **Database Scaling**: Run PostgreSQL with connection pooling (PgBouncer), read replicas for `/api/ops/*` and `/api/orders` history, and partition `order_events` & `rider_location_history` by month.
5. **External Routing ETA**: Swap haversine × `1.35` city road factor with cached OSRM / Google Routes ETA matrix calls during `rider_to_pickup` and `in_transit` phases.
