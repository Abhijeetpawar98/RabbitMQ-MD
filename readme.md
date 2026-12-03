# Generic Queue Service — Design & Implementation Spec

> **Audience:** engineers and GitHub Copilot implementing/changing the generic queue service.
> **Goal:** a reusable RabbitMQ-based queue service that moves work between async HTTP services (first use case: document pipeline OCR → Chunking → Embedding) with **zero message loss**, **full traceability**, and **minimum queues**.

---

## 0. TL;DR (read this first)

1. A message is **never removed** from RabbitMQ until the **next owner has confirmed** it:
   - **Into the broker:** reply to the caller only after a **publisher confirm**.
   - **Out of the broker:** **ack** only after the target API returns **2xx/202**.
2. **5 queues total**: 3 work queues + 1 shared retry queue + 1 shared DLQ.
3. **Never** `nack(requeue=true)` in a loop. **Never** use auto-ack.
4. Temporary error → publish copy to **retry** (confirm) → ack original.
   Permanent error / retries exhausted → `nack(requeue=false)` → broker moves it to **DLQ**.
5. Every message carries `correlation_id` (same for the whole journey) and `message_id` (unique per message, reused on retries). The `message_id` is sent to APIs as an **Idempotency-Key**.
6. Worst case for any crash = **duplicate**, never **loss**. Duplicates are absorbed by API idempotency.

---

## 1. Context & Ownership

### 1.1 The pipeline (first consumer of this service)

```mermaid
flowchart LR
    I[Ingestion] --> O[Azure OCR] --> C[Chunking] --> E[Embedding] --> R[Retrieval<br/>dense / sparse / ...]
```

- OCR, Chunking, Embedding APIs **already exist**, are **async** (return `202 Accepted` quickly), and **already own their database (Oracle) state, checkpoints and resume logic**.
- When a service finishes its work, it calls the queue service's **enqueue** endpoint to schedule the next step.

### 1.2 Who owns what

| Concern | Owner |
|---|---|
| RabbitMQ cluster, quorum replication (3 nodes), connection endpoint/credentials | **Platform team** (not changeable by us) |
| Exchanges, queues, DLQ, retry queue, queue arguments | **Queue service (us)** |
| Publish safety, consume/ack logic, retry, dead-lettering, replay, tracing, alerts | **Queue service (us)** |
| Business state, Oracle tables, step checkpoints, resume from failed step, async job tracking/watchdog | **Downstream services** (OCR / Chunking / Embedding) |

### 1.3 Responsibility boundary

The queue service's responsibility for a message **ends when the target API returns 2xx/202** and the message is acked. After that, the downstream service owns it (including detecting its own async job failures).

---

## 2. Architecture / Topology

### 2.1 Components

```mermaid
flowchart TB
    Caller["Caller<br/>(any service)"] -->|HTTP enqueue| ENQ["Queue Service<br/>Enqueue endpoint"]
    ENQ -->|"publish + confirm<br/>routing key = step"| EX(("doc-hub<br/>direct exchange"))

    EX -->|ocr| Q1[["ocr.queue"]]
    EX -->|chunking| Q2[["chunking.queue"]]
    EX -->|embedding| Q3[["embedding.queue"]]

    Q1 --> W["Queue Service<br/>Workers (manual ack)"]
    Q2 --> W
    Q3 --> W

    W -->|"HTTP call<br/>X-Correlation-Id, Idempotency-Key"| API["Target API<br/>(OCR / Chunk / Embed)"]
    API -. "on completion calls enqueue<br/>for next step (same correlation id)" .-> ENQ

    W -->|"temporary error:<br/>publish copy, confirm, ack"| RX(("doc-hub.retry<br/>topic exchange"))
    RX -->|"#"| RQ[["doc.retry<br/>TTL 30s"]]
    RQ -->|"TTL expires: dead-letter<br/>with ORIGINAL routing key"| EX

    W -->|"permanent error / exhausted:<br/>nack requeue=false"| DLX(("doc-hub.dlx<br/>topic exchange"))
    Q1 -. delivery-limit .-> DLX
    Q2 -. delivery-limit .-> DLX
    Q3 -. delivery-limit .-> DLX
    DLX -->|"#"| DLQ[["doc.dlq"]]

    DLQ --> RP["Replay tool"]
    RP -->|"republish to original<br/>routing key + confirm"| EX
```

### 2.2 Exchanges

| Name | Type | Durable | Purpose |
|---|---|---|---|
| `doc-hub` | direct | yes | Main routing. Routing key = step name (`ocr`, `chunking`, `embedding`). |
| `doc-hub.retry` | topic | yes | Entry to the shared retry queue. Bound with `#` so any routing key is accepted and **preserved**. |
| `doc-hub.dlx` | topic | yes | Dead-letter exchange for all work queues. Bound with `#` to `doc.dlq`. |

### 2.3 Queues (5 total)

All queues: `x-queue-type=quorum` (replication handled by platform), `durable=true`.

| Queue | Bound to | Arguments | Purpose |
|---|---|---|---|
| `ocr.queue` | `doc-hub` / `ocr` | `x-dead-letter-exchange=doc-hub.dlx`, `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish`, `x-delivery-limit=10` | OCR work |
| `chunking.queue` | `doc-hub` / `chunking` | same as above | Chunking work |
| `embedding.queue` | `doc-hub` / `embedding` | same as above | Embedding work |
| `doc.retry` | `doc-hub.retry` / `#` | `x-message-ttl=30000`, `x-dead-letter-exchange=doc-hub` (**no** dead-letter routing key → original key is kept), `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish` | Delayed retry for all steps |
| `doc.dlq` | `doc-hub.dlx` / `#` | `x-overflow=reject-publish`, **no TTL, no length limit** | Parking lot for failed messages |

**Why each argument matters**

| Argument | Without it |
|---|---|
| `x-dead-letter-exchange` | A rejected/expired message is **silently deleted**. |
| `x-dead-letter-strategy=at-least-once` | Moving to DLQ can lose a message during a failure (default is at-most-once). Requires `x-overflow=reject-publish`. RabbitMQ 3.10+. |
| `x-overflow=reject-publish` | Default `drop-head` **deletes the oldest message** when the queue is full. With reject-publish, the publisher gets a nack → we return 503 → caller retries. |
| `x-delivery-limit` | A message that crashes the worker every time loops forever. With it, after N deliveries the broker dead-letters it. (RabbitMQ 4.x defaults to 20 and **drops** it if no DLX is set.) |
| `x-message-ttl` on `doc.retry` | No delay — retry would hammer a down API. Use a **single fixed TTL per retry queue** (never per-message varying TTL in one queue: expiry only happens at the head). |

**Topology declaration rules**
- Declare all exchanges/queues/bindings **idempotently at service startup** with exactly the arguments above.
- If a queue already exists with different arguments, RabbitMQ returns `PRECONDITION_FAILED` → service must **fail fast and log clearly** (do not silently continue). Changing arguments requires a migration (new queue name or delete+recreate when empty).

**Optional extension — exponential backoff:** add more retry queues with increasing TTL (`doc.retry.30s`, `doc.retry.2m`, `doc.retry.10m`) and choose by retry count. Default design uses one.

---

## 3. Message Envelope & Identity

### 3.1 Fields

| Field | Where | Set by | Rule |
|---|---|---|---|
| `correlation_id` | AMQP property `correlation_id` | Caller on first enqueue; generated by queue service if absent | **Same for the whole journey** of one record (OCR → chunk → embed). Never changed. |
| `message_id` | AMQP property `message_id` | Queue service at enqueue | **Unique per logical message.** **Kept the same on retries** of that message. New value for the next step. |
| `parent_id` | header `x-parent-id` | Queue service at enqueue (from incoming `X-Message-Id` if present) | `message_id` of the previous step's message → builds the chain. |
| `step` | routing key | Caller | `ocr` / `chunking` / `embedding` (generic: any configured step). |
| `x-retry` | header | Worker | Retry counter. 0 on first publish. |
| `x-first-failed-at`, `x-last-error` | headers | Worker on retry/DLQ | Diagnostics. |
| `delivery_mode` | AMQP property | Queue service | Always `2` (persistent). |
| `timestamp` | AMQP property | Queue service | Enqueue time. |
| body | payload | Caller | `{ "api": "...", "method": "POST", "body": {...} }` — target call definition. Keep small; pass references (blob paths), not files. |

### 3.2 How the same ID travels through 3 queues (generic, domain-agnostic)

```mermaid
sequenceDiagram
    participant Ing as Ingestion
    participant QS as Queue Service
    participant OCR as OCR API
    participant CH as Chunk API
    participant EM as Embed API

    Ing->>QS: enqueue(step=ocr) [X-Correlation-Id: abc-123 or none]
    QS-->>Ing: 202 {correlation_id: abc-123, message_id: m1}
    QS->>OCR: call (X-Correlation-Id: abc-123, Idempotency-Key: m1)
    OCR-->>QS: 202 → ack m1
    Note over OCR: async OCR runs...
    OCR->>QS: enqueue(step=chunking) [X-Correlation-Id: abc-123, X-Message-Id: m1]
    QS->>CH: call (corr abc-123, key m2, parent m1)
    CH-->>QS: 202 → ack m2
    CH->>QS: enqueue(step=embedding) [X-Correlation-Id: abc-123, X-Message-Id: m2]
    QS->>EM: call (corr abc-123, key m3, parent m2)
    EM-->>QS: 202 → ack m3
```

Result:
```
ocr.queue        correlation_id=abc-123  message_id=m1
chunking.queue   correlation_id=abc-123  message_id=m2  parent_id=m1
embedding.queue  correlation_id=abc-123  message_id=m3  parent_id=m2
```

**Same `correlation_id` = same record**, in any domain.

---

## 4. Producer Side (Enqueue)

### 4.1 Flow

```mermaid
sequenceDiagram
    participant C as Caller
    participant QS as Enqueue endpoint
    participant B as RabbitMQ

    C->>QS: POST /enqueue {step, api, method, body} + headers
    QS->>QS: validate; resolve correlation_id; new message_id
    QS->>B: basic.publish(doc-hub, step, persistent, mandatory)
    alt broker confirms (ack) within timeout
        B-->>QS: confirm ack
        QS-->>C: 202 {correlation_id, message_id}
    else nack / basic.return (unroutable) / timeout / connection error
        QS-->>C: 503 (caller must retry)
    end
```

### 4.2 Rules

1. **Publisher confirms ON** for every publishing channel.
2. `delivery_mode=2` (persistent) on every message.
3. `mandatory=true` and handle `basic.return` → treat as **failure** (unroutable = unknown step / missing binding).
4. Confirm wait timeout (e.g. **5s**). Timeout = failure.
5. **Return 202 only after confirm.** Otherwise 503. **Never buffer messages in memory** in the service (a pod crash would lose them).
6. Validate `step` against configured steps before publishing → 400 for unknown steps.
7. If incoming `X-Correlation-Id` is present → reuse it; else generate UUID. If `X-Message-Id` present → store as `x-parent-id`.

---

## 5. Consumer Side (Worker)

### 5.1 Per-message decision flow

```mermaid
flowchart TB
    A["Message delivered<br/>(stays in queue, UNACKED)"] --> B["Call target API<br/>timeout e.g. 30s<br/>headers: X-Correlation-Id, Idempotency-Key = message_id"]
    B --> S{"Result?"}
    S -->|"2xx / 202"| ACK["basic.ack<br/>(API owns it now)"]
    S -->|"408 / 429 / 5xx / timeout / connection error"| R{"x-retry < MAX_RETRY?"}
    S -->|"other 4xx (bad payload)"| D["basic.nack requeue=false<br/>→ doc-hub.dlx → doc.dlq"]
    R -->|yes| P["Publish copy to doc-hub.retry<br/>same routing key, same message_id,<br/>x-retry + 1, x-last-error<br/>WAIT FOR CONFIRM"]
    P -->|confirmed| ACK2["basic.ack original"]
    P -->|"confirm failed"| NR["Do NOT ack.<br/>Close channel / let it redeliver"]
    R -->|no| D
```

### 5.2 Rules

1. `auto_ack=false` **always**.
2. `prefetch` (QoS) per worker: default **10**; configurable per queue (use 1 for slow steps).
3. HTTP timeout to target API (e.g. **30s**), always far below broker `consumer_timeout` (default 30 min).
4. Send headers: `X-Correlation-Id`, `X-Message-Id`, `Idempotency-Key = message_id`, `X-Retry`.
5. **Error classification**

   | Result | Class | Action |
   |---|---|---|
   | 2xx (incl. 202) | success | ack |
   | 408, 429, 5xx, timeout, connection refused, DNS/TLS error | temporary | retry (via retry queue) until `MAX_RETRY` (default 5), then DLQ |
   | 400, 401, 403, 404, 409, 413, 422 and other 4xx | permanent | DLQ immediately |
   | Unknown exception in worker code before call | temporary | retry |

6. **Retry order is mandatory:** publish copy → **confirm** → ack original. A crash between them = duplicate, never loss.
7. **Never** `nack(requeue=true)` in a loop (counts toward delivery limit, hot-loops the API).
8. Use a **separate channel for publishing** (with confirms) and consuming in each worker.
9. Log every outcome (see §8).

### 5.3 Concurrency

- Deployment: **2 replicas × 4 workers** (configurable).
- One connection per pod (or per worker if client library is not thread-safe, e.g. pika), **one channel per worker thread**. Never share a channel across threads.
- Queues consumed per deployment are configurable (`QUEUES=ocr.queue,chunking.queue,embedding.queue`), so slow steps can be scaled separately later.

### 5.4 Graceful shutdown (Kubernetes SIGTERM)

1. Stop accepting new HTTP enqueue requests (readiness → false).
2. `basic.cancel` all consumers (stop receiving).
3. Wait for in-flight messages to finish (ack/retry/DLQ) up to grace period (e.g. 25s; `terminationGracePeriodSeconds` > this).
4. Close channels and connection.
Any message still unacked is automatically returned to the queue by the broker.

### 5.5 Connection resilience

- Heartbeat 30–60s.
- Auto-reconnect with **exponential backoff + jitter** (1s → 30s cap).
- On reconnect: re-declare topology (idempotent), re-open channels, re-enable confirms, re-register consumers.
- Readiness probe = connected + consumers registered.

---

## 6. Retry & DLQ Mechanics (how the broker does the work)

### 6.1 Retry path

```mermaid
sequenceDiagram
    participant Q as ocr.queue
    participant W as Worker
    participant API as OCR API
    participant RX as doc-hub.retry
    participant RQ as doc.retry (TTL 30s)
    participant EX as doc-hub

    Q->>W: deliver m1 (x-retry=0)
    W->>API: call
    API-->>W: 503
    W->>RX: publish copy m1, routing key "ocr", x-retry=1
    RX-->>W: confirm
    W->>Q: ack original
    RX->>RQ: route (#)
    Note over RQ: waits 30s
    RQ->>EX: TTL expired → dead-letter, key "ocr" kept
    EX->>Q: back in ocr.queue
    Q->>W: deliver m1 (x-retry=1)
```

### 6.2 DLQ path

```mermaid
sequenceDiagram
    participant Q as embedding.queue
    participant W as Worker
    participant API as Embed API
    participant DLX as doc-hub.dlx
    participant DLQ as doc.dlq

    Q->>W: deliver m3 (x-retry=5)
    W->>API: call
    API-->>W: 500
    Note over W: x-retry == MAX_RETRY
    W->>Q: nack requeue=false
    Q->>DLX: dead-letter (at-least-once) + x-death header
    DLX->>DLQ: route (#)
    Note over DLQ: x-death says: queue=embedding.queue, reason=rejected
```

`x-death` header (added by broker) tells **exactly where and why** it died: `queue`, `reason` (`rejected` / `expired` / `delivery_limit` / `maxlen`), `count`, `time`, `routing-keys`.

### 6.3 Replay tool

- Input filters: by source queue (from `x-death`), by `correlation_id`, by time range, or all. Supports **dry-run** (list only).
- For each selected message in `doc.dlq`:
  1. Publish to `doc-hub` with **original routing key** (from `x-death[0].routing-keys`), same `correlation_id` and `message_id`, `x-retry=0`, header `x-replayed=true`.
  2. Wait for confirm.
  3. Ack the DLQ message.
- Expose as admin endpoint or CLI. Log every replay.

---

## 7. Message Lifecycle (every possible state)

```mermaid
stateDiagram-v2
    [*] --> Publishing: enqueue request
    Publishing --> Rejected503: no confirm / nack / unroutable
    Rejected503 --> [*]: caller retries
    Publishing --> Ready: confirmed (202 to caller)
    Ready --> Unacked: delivered to worker
    Unacked --> Ready: worker crash / connection lost / consumer timeout (redelivered)
    Unacked --> Acked: API 2xx/202
    Unacked --> InRetry: temporary error (copy confirmed, original acked)
    InRetry --> Ready: TTL expires, back to original queue
    Unacked --> DLQ: permanent error / retries exhausted (nack)
    Ready --> DLQ: delivery-limit reached
    DLQ --> Ready: replay tool
    Acked --> [*]: downstream service owns it
```

**Invariant:** at any moment a message is in exactly one of: *caller (got 503)*, *work queue (ready/unacked)*, *doc.retry*, *doc.dlq*, *acked by API*. There is no state where it can disappear.

---

## 8. Failure Matrix (all permutations)

| # | Failure | What happens | Lost? | Notes |
|---|---|---|---|---|
| 1 | Caller → enqueue, broker unreachable | Publish fails → 503 | No | Caller retries |
| 2 | Broker nacks publish / queue full (reject-publish) | 503 | No | Alert on 503 rate |
| 3 | Unknown step / no binding | `basic.return` → 503 (or 400 if validated) | No | |
| 4 | Enqueue pod crashes after publish, before 202 | Message in queue; caller sees error and retries | No | **Duplicate** → idempotency |
| 5 | Worker crashes after delivery, **before** calling API | Connection drops → redelivered to another worker (`redelivered=true`) | No | |
| 6 | Network drop worker↔broker before ack | Channel closes → redelivered | No | |
| 7 | Worker hangs | HTTP timeout (30s) fires → retry path. Backstop: broker `consumer_timeout` closes channel → redelivered | No | |
| 8 | API called successfully, worker crashes **before ack** | Redelivered → API called again | No | **Duplicate** → Idempotency-Key |
| 9 | API 202 response lost (timeout) | Treated as temporary → retry → API called again | No | **Duplicate** → Idempotency-Key |
| 10 | API down (5xx/refused) | Retry every 30s up to MAX_RETRY, then DLQ | No | Alert on retry volume |
| 11 | API rate-limits (429) | Retry path | No | |
| 12 | Bad payload (4xx) | DLQ immediately | No | Fix & replay |
| 13 | Poison message crashes worker every time | Delivery count rises → at `x-delivery-limit` broker dead-letters to DLQ | No | `reason=delivery_limit` |
| 14 | Retry publish not confirmed | Original **not** acked → redelivered | No | |
| 15 | Crash between retry confirm and original ack | Both copies exist | No | **Duplicate** → idempotency |
| 16 | One RabbitMQ node down | Quorum (3) keeps working | No | Platform-owned |
| 17 | Two RabbitMQ nodes down | Queue unavailable → publishes fail → 503; consumers pause | No | Caller retries |
| 18 | Pod killed (SIGTERM / deploy) | Graceful shutdown; unacked returned | No | |
| 19 | Queue argument mismatch on startup | Fail fast, alert | No | Requires migration |
| 20 | Async job fails **after** 202 (e.g. OCR job errors later) | Outside queue service | — | **Downstream service** must detect (callback/poll/watchdog) and re-enqueue |

---

## 9. Contract for Services Using This Queue Service

Every downstream service MUST:

1. **Be idempotent** on `Idempotency-Key` (= `message_id`): a repeated key must not cause double side effects.
2. **Return 202 quickly** (well under the worker HTTP timeout). Long work must be async.
3. Return **4xx only for permanent errors** (bad input), **5xx/429 for temporary** ones.
4. When finished, call `POST /enqueue` for the next step and **pass back `X-Correlation-Id`** (and `X-Message-Id` of the message it processed, for `parent_id`).
5. Treat a 503 from enqueue as "not accepted" and **retry** it.
6. Own its business state, checkpoints, resume-from-failed-step logic and detection of async job failures after 202.
7. Keep payloads small (references to blob storage, not file contents).

---

## 10. Observability

### 10.1 Structured log per event

Fields: `event`, `correlation_id`, `message_id`, `parent_id`, `queue`, `step`, `x_retry`, `redelivered`, `http_status`, `latency_ms`, `error`, `pod`, `timestamp`.

Events: `enqueued`, `enqueue_failed`, `delivered`, `api_called`, `acked`, `retry_scheduled`, `dead_lettered`, `replayed`, `redelivered`.

Searching logs by `correlation_id` shows the full journey and the exact step where it stopped.

### 10.2 Metrics

- Enqueue: requests, 202 vs 503, confirm latency.
- Worker: delivered, acked, retried, dead-lettered (per queue/step), API latency, redelivered count.
- Broker (platform/management API): ready, unacked, consumers per queue, `doc.dlq` depth, `doc.retry` depth.

### 10.3 Alerts

| Alert | Condition |
|---|---|
| DLQ not empty | `doc.dlq` depth > 0 |
| No consumers | any work queue consumers = 0 for > 1 min |
| Backlog growing | ready messages increasing for > 10 min |
| Retry storm | `doc.retry` depth or retry rate above threshold |
| Enqueue failures | 503 rate > 0 for > 1 min |
| Redelivery spike | redelivered rate above threshold (crash loops) |

---

## 11. Configuration (environment variables)

| Key | Default | Meaning |
|---|---|---|
| `RABBITMQ_URL` | (platform) | Connection string |
| `EXCHANGE_MAIN` | `doc-hub` | Main exchange |
| `EXCHANGE_RETRY` | `doc-hub.retry` | Retry exchange |
| `EXCHANGE_DLX` | `doc-hub.dlx` | Dead-letter exchange |
| `STEPS` | `ocr,chunking,embedding` | Allowed routing keys; queue name = `<step>.queue` |
| `QUEUES_TO_CONSUME` | all step queues | Which queues this deployment consumes |
| `RETRY_QUEUE` / `RETRY_TTL_MS` | `doc.retry` / `30000` | Retry delay |
| `DLQ` | `doc.dlq` | Dead-letter queue |
| `DELIVERY_LIMIT` | `10` | Quorum delivery limit |
| `MAX_RETRY` | `5` | App-level retries before DLQ |
| `PREFETCH` | `10` | Per-worker prefetch (overridable per queue) |
| `WORKERS_PER_POD` | `4` | Worker threads/consumers per pod |
| `HTTP_TIMEOUT_S` | `30` | Target API timeout |
| `CONFIRM_TIMEOUT_S` | `5` | Publisher confirm wait |
| `HEARTBEAT_S` | `30` | AMQP heartbeat |
| `SHUTDOWN_GRACE_S` | `25` | Graceful shutdown wait |

Adding a new pipeline step = add to `STEPS` (queue + binding are declared automatically). No code change → the service stays generic.

---

## 12. Implementation Checklist (for Copilot)

Adapt to the existing codebase language and RabbitMQ client library.

**Topology**
- [ ] Declare 3 exchanges, 5 queues, bindings exactly as §2 at startup (idempotent); fail fast on `PRECONDITION_FAILED`.
- [ ] Generate work queues from `STEPS` config.

**Enqueue**
- [ ] Confirm-select on publisher channel; persistent; mandatory; handle `basic.return`.
- [ ] Wait for confirm with timeout; 202 only after ack; 503 otherwise; 400 for unknown step.
- [ ] Resolve/propagate `correlation_id`, new `message_id`, `x-parent-id`, `x-retry=0`, timestamp.
- [ ] Return `{correlation_id, message_id}`.

**Worker**
- [ ] Manual ack; per-worker channel; configurable prefetch; separate confirm-enabled publish channel.
- [ ] HTTP call with timeout and headers (`X-Correlation-Id`, `X-Message-Id`, `Idempotency-Key`, `X-Retry`).
- [ ] Error classification per §5.2.
- [ ] Retry: publish copy to `doc-hub.retry` with same routing key & `message_id`, `x-retry+1`, `x-last-error` → confirm → ack original; if confirm fails, do not ack.
- [ ] Permanent/exhausted: `nack(requeue=false)`.
- [ ] Never `requeue=true` loops; never auto-ack.
- [ ] Log `redelivered` flag.

**Resilience**
- [ ] Heartbeats; auto-reconnect with backoff + jitter; re-declare/re-consume on reconnect.
- [ ] Graceful SIGTERM shutdown (§5.4); readiness/liveness probes.

**Replay tool**
- [ ] Filter by source queue / correlation_id / time; dry-run; publish to original routing key → confirm → ack DLQ message; mark `x-replayed`.

**Observability**
- [ ] Structured logs (§10.1), metrics (§10.2), alerts (§10.3).

---

## 13. Acceptance / Chaos Tests (definition of "perfect")

| # | Test | Expected |
|---|---|---|
| 1 | Kill worker pod mid-API-call | Message redelivered; processed once more; API dedupes |
| 2 | Stop target API | Messages cycle through `doc.retry` every 30s; after `MAX_RETRY` land in `doc.dlq` with correct `x-death` |
| 3 | API returns 400 | Message goes straight to `doc.dlq` |
| 4 | Restart one RabbitMQ node | No loss; processing continues |
| 5 | Fill a queue to max length | Enqueue returns 503; nothing dropped |
| 6 | Cut network during publish | No 202 returned; caller retries; no loss |
| 7 | Poison message that crashes worker | Lands in DLQ with `reason=delivery_limit` |
| 8 | Rolling deploy under load | No loss; only possible duplicates |
| 9 | Replay DLQ after API fixed | Messages return to original queues and complete |
| 10 | Trace one `correlation_id` | Logs show every hop: enqueued → delivered → acked per step |

**Pass criterion:** for N messages enqueued with 202, after all tests: `acked_by_API (unique message_id) + in doc.dlq = N`. Zero missing.

---

## 14. Glossary

- **Quorum queue:** replicated RabbitMQ queue (3 nodes here, platform-managed); survives 1 node failure.
- **Publisher confirm:** broker acknowledgement that a published message is safely stored.
- **Ack / Nack:** consumer telling the broker a message is done / failed.
- **DLX / DLQ:** dead-letter exchange / queue where rejected, expired or over-limit messages go instead of being deleted.
- **TTL:** time-to-live; used on `doc.retry` to create a delay.
- **Delivery limit:** max deliveries of one message before the broker dead-letters it.
- **Correlation ID:** one ID for the whole journey of a record across steps.
- **Message ID / Idempotency-Key:** unique ID per message so repeated deliveries cause no double effects.
