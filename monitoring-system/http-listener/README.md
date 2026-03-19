# HTTP Listener - Write-Only Producer

A strict write-only HTTP listener for time-series metric ingestion, acting as a producer in the distributed pipeline:

```plain
HTTP → RabbitMQ → Consumers → TSDB
```

## Architecture

```plain
┌─────────────────────────────────────────────────────────────────┐
│                      HTTP Listener                              │
│                      (Write-Only)                               │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  POST /ingest/metrics                                           │
│         │                                                       │
│         ▼                                                       │
│  ┌─────────────┐                                                │
│  │  Validate   │ ← Strict payload validation                   │
│  └─────┬───────┘                                                │
│        │                                                        │
│        ▼                                                        │
│  ┌─────────────┐                                                │
│  │  Generate   │ ← ID = H(hostname, category, timestamp)       │
│  │     ID      │   Deterministic, collision-resistant           │
│  └─────┬───────┘                                                │
│        │                                                        │
│        ▼                                                        │
│  ┌─────────────┐                                                │
│  │   Enrich    │ ← Add: id, ingest_timestamp, source_ip,       │
│  └─────┬───────┘                version                         │
│        │                                                        │
│        ▼                                                        │
│  ┌─────────────┐                                                │
│  │ Backpressure│ ← Check queue depth, apply throttle if needed │
│  │   Check     │                                                │
│  └─────┬───────┘                                                │
│        │                                                        │
│        ▼                                                        │
│  ┌─────────────┐                                                │
│  │   Publish   │ ← RabbitMQ with confirm channel               │
│  │  (Retry)    │   Exponential backoff on failure              │
│  └─────────────┘                                                │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
                       ┌───────────┐
                       │ RabbitMQ  │
                       └───────────┘
```

## Features

### ✅ Strict Write-Only Interface
- Only `POST /ingest/metrics` is allowed for data ingestion
- No read operations, no ambiguity
- Optional `/health` and `/metrics` for observability

### ✅ Deterministic ID Generation
```plain
ID = SHA256(normalize(hostname) | normalize(category) | normalize(timestamp))[:32]
```
- Stable: same input → same output
- Collision-resistant: negligible probability
- Idempotent: `f(m) = f(f(m))`

### ✅ RabbitMQ Confirm Channel
- Guaranteed delivery confirmation
- No silent losses
- Transaction-like semantics

### ✅ Bounded Retry with Exponential Backoff
```plain
delay_k = min(base × 2^k, max)
```
- Limited attempts (configurable)
- Full logging
- Explicit failure

### ✅ Backpressure Control
| Level | Queue Depth | Action |
|-------|-------------|--------|
| NORMAL | < θ₁ | Continue normally |
| WARNING | ≥ θ₁ | Log alert |
| SLOWDOWN | ≥ θ₂ | Add delay |
| REJECT | ≥ θ₃ | HTTP 429 |

### ✅ Observability
- Prometheus metrics at `/metrics`
- JSON structured logs
- Correlation by message ID
- Latency tracking

## Quick Start

### Installation

```bash
cd http-listener
npm install
```

### Configuration

Copy the example environment file:
```bash
cp .env.example .env
```

Key configuration options:
```bash
# Server
SERVER_PORT=3000
MAX_PAYLOAD_SIZE=1048576

# RabbitMQ
RABBITMQ_URL=amqp://guest:guest@localhost:5672
RABBITMQ_EXCHANGE=metrics.exchange

# Retry
RABBITMQ_RETRY_ATTEMPTS=5
RABBITMQ_RETRY_BASE_MS=100

# Backpressure thresholds
BACKPRESSURE_WARNING_THRESHOLD=1000
BACKPRESSURE_SLOWDOWN_THRESHOLD=5000
BACKPRESSURE_REJECT_THRESHOLD=10000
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

## API Reference

### POST /ingest/metrics

Ingest a single metric point.

**Request:**
```http
POST /ingest/metrics
Content-Type: application/json

{
  "hostname": "server-1",
  "category": "system",
  "timestamp": 1735689600,
  "metrics": {
    "cpu": 0.75,
    "memory": 62.3
  }
}
```

**Response (Success):**
```json
{
  "status": "accepted",
  "message_id": "a1b2c3d4e5f6...",
  "routing_key": "metrics.server-1.system",
  "ingest_timestamp": 1735689601,
  "request_id": "1735689601000-abc123def"
}
```

**Response (Validation Error):**
```json
{
  "error": "Bad Request",
  "message": "Payload validation failed",
  "details": [
    {
      "field": "hostname",
      "message": "hostname must be a string"
    }
  ],
  "request_id": "..."
}
```

**Response (Backpressure):**
```json
{
  "error": "Too Many Requests",
  "message": "Service temporarily unavailable due to high load",
  "retry_after_ms": 1000,
  "request_id": "..."
}
```

### GET /health

Health check endpoint.

**Response:**
```json
{
  "status": "healthy",
  "connected": true,
  "timestamp": "2024-01-01T00:00:00.000Z"
}
```

### GET /metrics

Prometheus metrics endpoint.

**Response:**
```plain
# HELP http_requests_total Counter metric
# TYPE http_requests_total counter
http_requests_total{status="200",success="true"} 1000

# HELP publish_duration_ms Histogram metric
# TYPE publish_duration_ms histogram
publish_duration_ms_bucket{le="1"} 500
...
```

## Payload Specification

```typescript
interface MetricPayload {
  hostname: string;    // Required, 1-256 chars, alphanumeric/dots/hyphens
  category: string;    // Required, 1-128 chars, alphanumeric/slashes
  timestamp: number;   // Required, Unix timestamp (integer), year 2000-2100
  metrics: {           // Required, 1-50 metrics
    [key: string]: number;  // key: max 64 chars, value: finite number
  };
}
```

### Validation Rules

| Field | Constraint |
|-------|-----------|
| `hostname` | 1-256 chars, `^[a-zA-Z0-9][a-zA-Z0-9\-._]*[a-zA-Z0-9]$` |
| `category` | 1-128 chars, `^[a-zA-Z0-9][a-zA-Z0-9\-._/]*$` |
| `timestamp` | Integer between 946684800 (2000) and 4102444800 (2100) |
| `metrics` | Object with 1-50 keys |
| `metrics.*.key` | String, max 64 chars |
| `metrics.*.value` | Finite number |

## Error Mapping

| Condition | HTTP Status | Code |
|-----------|-------------|------|
| Invalid payload | 400 | Bad Request |
| Payload too large | 413 | Payload Too Large |
| Method not allowed | 405 | Method Not Allowed |
| Not found | 404 | Not Found |
| Backpressure | 429 | Too Many Requests |
| Publish failure | 500 | Internal Server Error |
| Shutting down | 503 | Service Unavailable |

## Graceful Shutdown

The listener handles `SIGTERM` and `SIGINT` gracefully:

1. **Stop intake** - New requests receive 503
2. **Wait for active requests** - With configurable timeout
3. **Flush pending messages** - Wait for RabbitMQ confirms
4. **Exit** - Clean shutdown

## Internal Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `http_requests_total` | Counter | Total HTTP requests |
| `http_reject_total` | Counter | Rejected requests by reason |
| `http_request_duration_ms` | Histogram | Request latency |
| `publish_success_total` | Counter | Successful publishes |
| `publish_fail_total` | Counter | Failed publishes |
| `publish_duration_ms` | Histogram | Publish latency |
| `retry_count` | Counter | Total retry attempts |
| `queue_depth` | Gauge | Estimated queue depth |
| `backpressure_*_total` | Counter | Backpressure events |
| `rabbitmq_connections` | Gauge | Active connections |

## Invariants

```plain
┌─────────────────────────────────────────────┐
│ POST-only = TRUE                            │
│ Id déterministe = TRUE                      │
│ Retry borné = TRUE                          │
│ Aucune perte silencieuse = TRUE             │
│ Observabilité = TRUE                        │
└─────────────────────────────────────────────┘
```

## Project Structure

```plain
http-listener/
├── src/
│   ├── index.ts          # Main entry point, HTTP server
│   ├── config.ts         # Configuration from environment
│   ├── validator.ts      # Strict payload validation
│   ├── id-generator.ts   # Deterministic ID generation
│   ├── publisher.ts      # RabbitMQ publisher with confirm
│   ├── backpressure.ts   # Queue monitoring & throttling
│   ├── metrics.ts        # Internal metrics collector
│   ├── logger.ts         # Structured JSON logging
│   └── types.ts          # TypeScript type definitions
├── package.json
├── tsconfig.json
├── .env.example
└── README.md
```

## Performance

- **Latency**: `L ≈ L_http + L_publish`
- **Throughput**: `T ≤ λ_publish`
- **Per-request**: O(1) (excluding I/O)
- **Non-blocking**: Event loop friendly

## License

MIT