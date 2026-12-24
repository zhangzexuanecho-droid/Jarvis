# Jarvis: Personal Deterministic AI Assistant Architecture

> **Document Status:** v1.0 (Frozen Baseline)  
> **Target Environment:** Single-node Ubuntu Linux Host (24/7 Local Deployment, Docker Compose)  
> **Primary Audience:** System Architect (Human / Superagent) & Implementation Agent (DeepSeek)

---

## 1. Core Philosophy & Design Principles

Jarvis is **NOT** a fully autonomous, LLM-driven agent framework. It is a **deterministic, event-driven software architecture** where Large Language Models (DeepSeek API) are strictly confined as stateless, schema-validated natural language processors.

### Non-Negotiable Architectural Invariants
1. **Deterministic Backbone First:** Scheduling, state management, deduplication, routing, and permissions are controlled 100% by deterministic code—never by LLM reasoning.
2. **Strict Privilege & Credential Isolation:** Every service runs in its own isolated container, holds **only** the credentials required for its narrow job, and runs as a non-root user.
3. **Single Source of Truth (SSOT):** Only the `core` service is permitted to connect to PostgreSQL. Workers and gateways MUST NOT access the database directly.
4. **LLM Quarantine (Zero Direct Execution):** Business modules MUST NOT call external LLM APIs directly. All inference passes through `llm-gateway` with strict budget circuit-breakers and Pydantic JSON schema validation.
5. **Data vs. Control Separation (Anti-Prompt Injection):** Untrusted external inputs (e.g., emails, web articles) are treated strictly as data. Classification calls have **zero tool-calling capabilities**.
6. **Human-in-the-Loop (HITL) for Side Effects:** Any state-mutating external action (creating calendar events, modifying tasks, deleting/archiving emails) requires explicit user confirmation via Telegram inline buttons.

---

## 2. System Topology & Service Boundaries

### High-Level Architecture Diagram

```mermaid
flowchart TB
    subgraph External["External World (Untrusted / Third-Party)"]
        TG_API["Telegram Bot API"]
        MAIL["Sink Gmail Account (IMAP/OAuth)<br/>← Forwarded from Personal + NTU"]
        DS_API["DeepSeek API"]
        WEB["arXiv / RSS / Calendar (Phase 2-3)"]
    end

    subgraph InternalNet["Docker Internal Bridge Network (jarvis-net, No Host Ports Exposed)"]
        TG_GW["telegram-gateway<br/>(aiogram v3, Long Polling)<br/>Secrets: TG_BOT_TOKEN, ALLOWED_USER_ID"]
        EMAIL_W["email-worker<br/>(Deterministic Funnel + Sanitizer)<br/>Secrets: MAIL_READONLY_CREDS"]
        RES_W["research-worker (Phase 2)<br/>Secrets: None"]
        
        REDIS[("Redis 7<br/>Streams Event Bus + Cache")]
        
        CORE["core (Orchestrator)<br/>FastAPI + Scheduler + Triage Engine<br/>+ MCP Server (Phase 4)<br/>Sole Owner of DB"]
        
        LLM_GW["llm-gateway<br/>Budget Circuit Breaker + Router<br/>Secrets: DEEPSEEK_API_KEY"]
        
        PG[("PostgreSQL 16 + pgvector<br/>Relational State + Vector Search")]
    end

    TG_API <-->|HTTPS Long Polling| TG_GW
    MAIL -->|Read-Only Fetch| EMAIL_W
    WEB -.->|Read-Only Fetch| RES_W
    LLM_GW -->|HTTPS| DS_API

    EMAIL_W -->|POST /v1/classify| LLM_GW
    EMAIL_W -->|XADD stream:events| REDIS
    RES_W -.->|XADD stream:events| REDIS

    REDIS -->|Consumer Group| CORE
    CORE <-->|SQLAlchemy Async| PG
    CORE -->|POST /v1/summarize| LLM_GW
    CORE -->|POST /internal/notify| TG_GW
    TG_GW -->|POST /v1/interactions| CORE
```

### Container Isolation & Permission Matrix

| Container | Role | Held Secrets (Mounted via `.env.<service>`) | Network & Data Permissions |
| :--- | :--- | :--- | :--- |
| **`core`** | Central orchestrator, notification triage (P0/P1/P2), idempotency guard, audit log, scheduler, future MCP host. | `DATABASE_URL`, `REDIS_URL`, `INTERNAL_SERVICE_TOKENS` | **Sole R/W access to PostgreSQL**; R/W Redis; outbound HTTP to `llm-gateway` & `telegram-gateway`. |
| **`llm-gateway`** | Unified DeepSeek proxy, daily token/USD circuit breaker, rate limiter, structured JSON output validator. | `DEEPSEEK_API_KEY`, `REDIS_URL`, `LLM_GW_AUTH_TOKEN` | Outbound HTTPS to DeepSeek API only; Redis for sliding-window budget counters. **Zero DB/Mail/Telegram access.** |
| **`telegram-gateway`** | Stateless UI shell. Long polling, strict single-user ID middleware, inline keyboard rendering. | `TELEGRAM_BOT_TOKEN`, `ALLOWED_TELEGRAM_USER_ID`, `CORE_API_TOKEN`, `TG_GW_AUTH_TOKEN` | Outbound HTTPS to Telegram API; internal HTTP to/from `core`. **Zero DB/LLM/Mail access.** |
| **`email-worker`** | Polls dedicated sink inbox, runs deterministic rule funnel, sanitizes HTML, invokes `llm-gateway` for ambiguous emails, publishes events. | `MAIL_HOST`, `MAIL_USER`, `MAIL_APP_PASSWORD`, `REDIS_URL`, `LLM_GW_AUTH_TOKEN` | Outbound IMAPS (read-only); internal HTTP to `llm-gateway`; `XADD` to Redis Streams. **Zero DB/Telegram/Write-Mail access.** |
| **`postgres`** | Persistent relational & vector storage (`pgvector/pgvector:pg16`). | `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Internal network only. Mounted host volume for persistence & backups. |
| **`redis`** | Event bus (Redis Streams with AOF persistence) & lightweight rate-limit counters (`redis:7-alpine`). | `REDIS_PASSWORD` | Internal network only. AOF enabled (`appendonly yes`). |

---

## 3. Dual-Track Execution Model

### Track A: Deterministic Background Pipelines (Phase 1–3)
Used for automated ingestion (Emails, arXiv Papers, Daily Briefings).

**Phase 1 Email Funnel Pipeline:**
1. **Ingestion (`email-worker`):** Polls sink Gmail via IMAP every $N$ minutes. Extracts `Message-ID`, headers (`From`, `To`, `Delivered-To`, `Subject`, `Date`), and plain-text body (HTML stripped, truncated to max 2,000 chars).
2. **Stage 1 — Deterministic Rule Funnel (`email-worker`):** Evaluates YAML-configured rules (Sender whitelist/blacklist, NTU domain regex, OTP/marketing keyword filters). Resolves ~70–80% of emails at **zero LLM cost**.
3. **Stage 2 — Bounded Semantic Classification (`llm-gateway`):** Only `AMBIGUOUS` emails are wrapped in strict XML data delimiters (`<untrusted_email>...</untrusted_email>`) and sent to `llm-gateway`. DeepSeek must return a Pydantic-validated JSON payload (`category`, `priority_suggestion`, `summary_zh`, `action_required`, `detected_deadline`).
4. **Event Publication:** `email-worker` generates a UUID `trace_id` and publishes an `EmailProcessedEvent` to Redis Stream `jarvis:events:email` with `idempotency_key = sha256(message_id)`.
5. **Orchestration & Triage (`core`):** Consumes event via Redis Consumer Group (`cg-core`). Checks PostgreSQL for `idempotency_key` (drops duplicates), persists record, and routes via **Notification Triage Engine**:
   * **P0 (Immediate Push):** Urgent NTU academic notices, interview invites, deadlines < 48h, system alerts → pushes immediately to `telegram-gateway` with inline action buttons.
   * **P1 (Batched Digest):** Normal important emails → queued in DB, flushed every 3 hours during active waking hours (08:00–23:00 SGT).
   * **P2 (Silent Archive):** Newsletters, papers, low-priority updates → archived for next day's Morning Briefing.

### Track B: Controlled Agentic Conversation (Phase 4)
Activated **only** when the authenticated user initiates a conversation in Telegram.
* `telegram-gateway` forwards user text to `core`.
* `core` exposes read-only tools via **MCP (Model Context Protocol)** (e.g., `search_emails`, `list_todos`, `query_papers`).
* Any write-intent tool returns a **Pending Action Proposal** stored in PostgreSQL and rendered as a Telegram `[Approve] / [Reject]` card. Execution happens strictly after signed callback confirmation.

---

## 4. Standardized Tech Stack & Engineering Rules

| Category | Mandatory Choice | Rationale |
| :--- | :--- | :--- |
| **Language** | Python `3.12+` | Native async I/O, unmatched AI/text ecosystem, Pydantic v2 support. |
| **Package & Workspace** | `uv` (Workspace Monorepo) | Deterministic lockfile (`uv.lock`), blazing fast Docker builds. |
| **Linting & Typing** | `ruff` + `mypy --strict` | Automated formatting, import sorting, and strict static type checking. |
| **Web / Internal RPC** | `FastAPI` + `uvicorn` + `httpx` | Async-native, auto-validated Pydantic v2 request/response contracts. |
| **Telegram Framework** | `aiogram v3` | Pure asyncio, built-in middleware & callback data factory. |
| **Database & ORM** | `PostgreSQL 16 (pgvector)` + `SQLAlchemy 2.0 (asyncpg)` + `Alembic` | Production ACID transactions, JSONB, migrations, future hybrid RAG. |
| **Event Bus** | `Redis 7` (`redis.asyncio` Streams) | Lightweight EDA with consumer groups, ACK, and Dead Letter Queue (DLQ). |
| **LLM Integration** | Official `openai` async SDK pointed at DeepSeek Base URL | Zero framework bloat; direct control over JSON mode, retries, and usage accounting. |
| **Observability** | `structlog` (JSON logs) + `X-Trace-ID` header/envelope propagation | End-to-end distributed request tracing across all 4 containers. |
| **Testing & CI** | `pytest` + `pytest-asyncio` + GitHub Actions | Automated unit/integration regression guards on every push. |

---

## 5. Monorepo Directory Structure

Implementation MUST strictly adhere to this workspace layout:

```text
jarvis/
├── docs/
│   ├── ARCHITECTURE.md            # This master document
│   ├── PHASE1_SPEC.md             # Detailed implementation ticket for Phase 1
│   └── adr/                       # Architecture Decision Records
├── packages/
│   └── shared_contracts/          # Shared Pydantic v2 schemas, Event Envelopes, Logging & Auth utils
│       ├── pyproject.toml
│       └── src/shared_contracts/
│           ├── events.py          # EventEnvelope, EmailProcessedEvent, etc.
│           ├── llm.py             # ClassifyEmailRequest, ClassifyEmailResponse
│           ├── notifications.py   # TelegramPushRequest, InlineButton, CallbackPayload
│           ├── logging.py         # structlog JSON setup + trace_id contextvar
│           └── security.py        # Internal Bearer token dependency
├── services/
│   ├── core/                      # FastAPI orchestrator, DB models, Alembic migrations, Triage Engine
│   │   ├── Dockerfile
│   │   ├── pyproject.toml
│   │   ├── alembic/
│   │   └── src/core/
│   ├── llm_gateway/               # DeepSeek client, Budget Circuit Breaker, Prompt Templates
│   │   ├── Dockerfile
│   │   ├── pyproject.toml
│   │   └── src/llm_gateway/
│   ├── telegram_gateway/          # aiogram v3 bot + internal HTTP notification receiver
│   │   ├── Dockerfile
│   │   ├── pyproject.toml
│   │   └── src/telegram_gateway/
│   └── email_worker/              # Provider abstraction (IMAP), YAML rule funnel, HTML sanitizer
│       ├── Dockerfile
│       ├── pyproject.toml
│       ├── config/rules.example.yaml
│       └── src/email_worker/
├── infra/
│   ├── docker-compose.yml         # Production-hardened multi-container orchestration
│   ├── docker-compose.dev.yml     # Local dev overrides (exposed DB/Redis ports for debugging)
│   └── env/                       # .env.<service>.example templates (real .env files gitignored)
├── tests/                         # Cross-service integration & contract tests
├── .github/workflows/ci.yml       # ruff + mypy + pytest pipeline
├── pyproject.toml                 # Root uv workspace configuration + ruff/mypy/pytest settings
├── Makefile                       # Standardized dev commands (lint, typecheck, test, up, down)
└── .gitignore
```

---

## 6. Cross-Service Contracts & Reliability Conventions

### 6.1 Standard Event Envelope (Redis Streams)
Every event published to Redis Streams MUST be serialized as JSON matching `EventEnvelope`:
* `event_id` (UUIDv4): Unique identifier of this message emission.
* `trace_id` (UUIDv4): Propagated across HTTP headers (`X-Trace-ID`) and Redis payloads for end-to-end log correlation.
* `event_type` (str): Dot-namespaced string (e.g., `email.processed.v1`).
* `idempotency_key` (str): Deterministic hash used by `core` to guarantee at-most-once side effects.
* `occurred_at` (ISO-8601 UTC datetime): Creation timestamp.
* `payload` (dict): Strictly typed Pydantic model payload.

### 6.2 Failure Handling & Dead Letter Queue (DLQ)
* Redis Consumer Groups MUST NOT auto-ACK. A message is `XACK`'d only after PostgreSQL commit succeeds.
* If processing fails with a transient error (network timeout), retry with exponential backoff up to 3 attempts.
* After 3 failed attempts (poison pill), move the payload + stack trace to `jarvis:dlq:<stream_name>`, `XACK` the original entry so the pipeline never stalls, and emit a `P0` system alert.

### 6.3 Internal Service Authentication
* Every internal HTTP endpoint (except `/healthz`) MUST require `Authorization: Bearer <SERVICE_TOKEN>`.
* Services validate incoming tokens using constant-time comparison (`hmac.compare_digest`).

---

## 7. Phased Delivery Roadmap

* **Phase 1 (Current Target — MVP Backbone & Email Funnel):** Monorepo scaffolding, Docker Compose isolation, `postgres` + `redis`, `llm-gateway` (DeepSeek + daily USD circuit breaker), `telegram-gateway` (whitelist + interactive cards), `core` (DB schema + idempotent consumer + P0/P1/P2 triage), `email-worker` (IMAP sink + YAML rules + LLM fallback).
* **Phase 2 (Morning Briefing & AI Research Radar):** Add zero-secret `research-worker` (arXiv + HuggingFace Daily Papers + RSS), `pgvector` semantic deduplication/scoring, automated 08:00 SGT Morning Briefing combining P1/P2 emails + top papers.
* **Phase 3 (To-Do, Deadlines & Calendar Loop):** Task & deadline tracker in `core`, Google Calendar API adapter, one-click Telegram button flow from email deadline extraction → calendar creation.
* **Phase 4 (Controlled Agentic Track & Host Watchdog):** Expose `core` tools via MCP Server for interactive Telegram chat with HITL confirmation for writes; add Ubuntu host watchdog (CPU temp, disk usage, container health, daily cost report).

---

## 8. Explicit Anti-Patterns (STRICT "DO NOT" RULES for Implementation Agent)

When generating code for this repository, the Implementation Agent **MUST NEVER**:
1. **DO NOT** introduce LangChain, LlamaIndex, CrewAI, AutoGen, or similar heavyweight agent frameworks.
2. **DO NOT** allow `email-worker`, `telegram-gateway`, or `llm-gateway` to import SQLAlchemy models or connect directly to PostgreSQL.
3. **DO NOT** call DeepSeek or OpenAI APIs from anywhere outside `services/llm_gateway/`.
4. **DO NOT** use `print()` for runtime logging; always use `structlog` bound with `trace_id`.
5. **DO NOT** hardcode secrets, user IDs, email addresses, or personal filtering rules in Python source files; load via Pydantic `BaseSettings` or YAML config files.
6. **DO NOT** expose PostgreSQL, Redis, or internal FastAPI ports to `0.0.0.0` in `infra/docker-compose.yml` (host bindings are permitted only in `docker-compose.dev.yml` bound to `127.0.0.1`).
7. **DO NOT** modify database tables manually without generating a corresponding Alembic migration script.
8. **DO NOT** cross-import code directly between `services/*`; all shared types MUST live in `packages/shared_contracts/`.