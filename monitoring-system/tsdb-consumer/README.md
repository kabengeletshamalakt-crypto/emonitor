# TSDB Consumer - RabbitMQ to Time-Series Database

A robust RabbitMQ consumer that persists metrics to the TSDB with exactly-once semantics.

## Architecture

```plain
┌─────────────────────────────────────────────────────────────────────┐
│                        TSDB Consumer                                 │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  RabbitMQ ──► Consumer ──► Micro-Batcher ──► TSDB Client            │
│                   │            │                │                     │
│                   ▼            ▼                ▼                     │
│              ACK/NACK     Flush Logic      Circuit Breaker           │
│                   │            │                │                     │
│                   ▼            ▼                ▼                     │
│                Retry      Size/Time        Failure Protection        │
│                   │                                              │      │
│                   ▼                                              │      │
│                 DLQ ◄────────── Max Retries ──────────────────────┘  │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

## Features

### ✅ Exactly-Once Effect
```plain
Delivery = AtLeastOnce
Effect = ExactlyOnce
```
Achieved through:
- Deterministic message ID
- Idempotent TSDB writes (`overwrite=true`)
- Duplicate detection

### ✅ Micro-Batching
Accumulate messages, flush when:
- **Size ≥ N** (configurable batch size)
- **Time ≥ Δt** (flush interval)

```plain
Batch triggers:
├── Size: batch.length >= MAX_SIZE
├── Time: batch.age >= FLUSH_INTERVAL
└── Shutdown: graceful flush
```

### ✅ ACK Strategy (Critical)
```plain
ACK(message) ⟺ TSDB Success
```
- No early acknowledgments
- ACK only after successful persistence
- NACK + requeue on transient failures

### ✅ Bounded Retry with Exponential Backoff
```plain
delay_k = min(base × 2^k, max)
```
- Configurable max attempts
- Jitter to prevent thundering herd
- Tracking via message headers

### ✅ DLQ (Dead Letter Queue)
```plain
retry(message) > MAX_RETRIES ⟹ DLQ
```
Cases routed to DLQ:
- Validation errors
- Persistent TSDB failures
- Poison messages

### ✅ Circuit Breaker
States: `CLOSED → OPEN → HALF_OPEN → CLOSED`

```plain
┌─────────┐ failures ≥ threshold ┌─────────┐
│ CLOSED  │ ───────────────────► │  OPEN   │
└────┬────┘                       └────┬────┘
     ▲                                 │
     │                                 │ timeout elapsed
     │ success ≥ threshold             ▼
     │                          ┌──────────┐
     └──────────────────────────│ HALF_OPEN│
                                └──────────┘
```

### ✅ Backpressure (Downstream)
Monitor TSDB health:
- Latency tracking
- Error rate calculation
- Adaptive worker count

| Level | Condition | Action |
|-------|-----------|--------|
| Normal | latency < threshold, error_rate < threshold | Continue |
| Slowdown | latency or error_rate high | Reduce workers |
| Paused | consecutive errors ≥ threshold | Stop consumption |

## Quick Start

### Installation

```bash
cd tsdb-consumer
npm install
```

### Configuration

```bash
cp .env.example .env
# Edit .env with your settings
```

Key configuration:
```bash
# RabbitMQ
RABBITMQ_URL=amqp://guest:guest@localhost:5672
RABBITMQ_QUEUE=metrics.queue
RABBITMQ_PREFETCH=100

# TSDB
TSDB_URL=http://localhost:8000
TSDB_TIMEOUT_MS=10000

# Batch
BATCH_MAX_SIZE=100
BATCH_FLUSH_INTERVAL_MS=50

# DLQ
DLQ_ENABLED=true
DLQ_MAX_RETRIES=5
```

### Running

Development:
```bash
npm run dev
```

Production:
```bash
npm run build
npm start
```

## Message Flow

### Input Message (from RabbitMQ)
```json
{
  "id": "a1b2c3d4e5f6...",
  "hostname": "server-1",
  "category": "system",
  "timestamp": 1735689600,
  "metrics": {
    "cpu": 0.75,
    "memory": 62.3
  },
  "tags": {
    "environment": "production"
  },
  "ingest_timestamp": 1735689601
}
```

### Batch Request to TSDB
```http
POST /api/v1/ingest/batch?overwrite=true
Content-Type: application/json

{
  "points": [
    {
      "hostname": "server-1",
      "category": "system",
      "timestamp": 1735689600,
      "metrics": { "cpu": 0.75, "memory": 62.3 },
      "tags": { "environment": "production" }
    },
    ...
  ]
}
```

### TSDB Response Handling
| Status Code | Action |
|-------------|--------|
| 2xx | ACK message |
| 4xx (client error) | Send to DLQ |
| 5xx (server error) | NACK + requeue |

## Observability

### Metrics (Prometheus format)
```plain
# Counters
messages_consumed_total
messages_acked_total
messages_nacked_total
messages_to_dlq_total
batches_processed_total
batches_failed_total

# Gauges
queue_depth
batch_current_size
workers_active
circuit_breaker_state

# Histograms
consume_latency_ms
batch_latency_ms
tsdb_latency_ms
processing_time_ms
```

### Logs (JSON structured)
```json
{
  "timestamp": "2024-01-01T00:00:00.000Z",
  "level": "info",
  "service": "tsdb-consumer",
  "message": "[BATCH] SUCCESS",
  "batch_size": 100,
  "latency_ms": 45.3,
  "ack_count": 98,
  "dlq_count": 2
}
```

### Health Check
```bash
curl http://localhost:3001/health
```

## Invariants

```plain
┌─────────────────────────────────────────┐
│ ACK ⟺ Persisted in TSDB                │
│ retry ≤ MAX_RETRIES                     │
│ DLQ active for failed messages          │
│ No silent losses                        │
│ Idempotence respected                   │
│ Circuit breaker protects TSDB           │
│ Backpressure prevents overload          │
└─────────────────────────────────────────┘
```

## Performance

**Latency:**
```plain
L = L_queue + L_batch + L_TSDB
```

**Throughput:**
```plain
T ≈ min(λ_consume, μ_TSDB)
```

**Optimizations:**
- Micro-batching reduces HTTP calls
- Connection pooling for TSDB
- Prefetch tuning for RabbitMQ
- Non-blocking event loop

## Error Handling

### Poison Messages
Messages that cannot be processed (validation errors, corrupt data) are:
1. Logged with full context
2. Sent to DLQ (if enabled)
3. ACKed to prevent infinite retry

### Transient Failures
Network errors, TSDB 5xx responses:
1. NACK with requeue
2. Retry with exponential backoff
3. After max retries → DLQ

### Circuit Breaker Open
When TSDB is unhealthy:
1. Stop batch processing
2. Pause consumption
3. Wait for recovery
4. Resume in HALF_OPEN state

## Project Structure

```plain
tsdb-consumer/
├── src/
│   ├── index.ts           # Main entry point
│   ├── config.ts          # Configuration
│   ├── types.ts           # TypeScript types
│   ├── logger.ts          # Structured logging
│   ├── metrics.ts         # Prometheus metrics
│   ├── consumer.ts        # RabbitMQ consumer
│   ├── batcher.ts         # Micro-batching
│   ├── tsdb-client.ts     # HTTP client
│   ├── circuit-breaker.ts # Circuit breaker
│   └── backpressure.ts    # Backpressure control
├── package.json
├── tsconfig.json
├── .env.example
└── README.md
```

## License

MIT