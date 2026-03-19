# Full Monitoring System v2
## Distributed CQRS Architecture with Eventual Consistency

```plain
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                           MONITORING SYSTEM ARCHITECTURE                                │
├─────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                         │
│   ┌──────────┐     ┌──────────────┐     ┌──────────┐     ┌───────────────┐            │
│   │  Agent   │────►│ HTTP Listener│────►│ RabbitMQ │────►│ Consumer-Store│            │
│   │ (Bash/   │     │  (Producer)  │     │          │     │   (WRITE)     │            │
│   │  Python/ │     └──────────────┘     └──────────┘     └───────┬───────┘            │
│   │   PS1)   │                                                    │                    │
│   └──────────┘                                                    ▼                    │
│                                                           ┌───────────────┐            │
│                                                           │  TSDB-WRITE   │            │
│                                                           │  (Primary)    │            │
│                                                           └───────┬───────┘            │
│                                                                   │                    │
│                              REPLICATION EVENT                    │                    │
│                              ────────────────────►                │                    │
│                                                                   ▼                    │
│                                                           ┌───────────────┐            │
│                                                           │Consumer-      │            │
│                                                           │  Replicate    │            │
│                                                           │  (CQRS Read   │            │
│                                                           │   Builder)    │            │
│                                                           └───────┬───────┘            │
│                                                                   │                    │
│                                                                   ▼                    │
│                                                           ┌───────────────┐            │
│   ┌──────────┐                                           │  TSDB-READ    │            │
│   │Dashboard │◄──────────────────────────────────────────│  (Clone)      │            │
│   │(Streamlit│     HTTP GET (Polling 5-10s)             │               │            │
│   │  )       │                                           └───────────────┘            │
│   └──────────┘                                                                        │
│                                                                                       │
└───────────────────────────────────────────────────────────────────────────────────────┘
```

## Architecture Components

### 1. Collection Agents (Multi-OS)
- **agent-linux.sh**: Bash agent for Linux systems
- **agent.py**: Python cross-platform agent
- **agent-windows.ps1**: PowerShell agent for Windows

**Features:**
- CPU, Memory, Disk, Network metrics
- Configurable collection interval (1-10s)
- Retry with exponential backoff
- Non-blocking operation

### 2. HTTP Listener (Producer)
- POST-only endpoint `/ingest/metrics`
- Strict payload validation
- Deterministic ID generation: `H(hostname, category, timestamp)`
- RabbitMQ publish with confirm channel
- Backpressure: HTTP 429 on overload

### 3. RabbitMQ
- **metrics.exchange** → **metrics.queue** → Consumer-Store
- **replication.exchange** → **replication.queue** → Consumer-Replicate
- **DLQ**: Dead Letter Queue for failed messages
- Durable queues with persistence

### 4. Consumer-Store (Write Path)
- Micro-batching (size ≥ N or time ≥ Δt)
- TSDB-Write ingestion
- ACK only after success
- Circuit breaker protection

### 5. TSDB-Write (Primary)
- Optimized for writes
- Idempotent via `overwrite=true`
- Publishes replication events after write

### 6. Consumer-Replicate (CQRS Read Builder)
- Consumes replication events
- Rebuilds read model in TSDB-Read
- Idempotent processing
- Eventual consistency

### 7. TSDB-Read (Clone)
- Optimized for queries
- Read-only access
- Dashboard queries this instance

### 8. Dashboard (Streamlit)
- Real-time visualization
- Polling: 5-10 second intervals
- Host/Category filtering
- Aggregation support
- Time series charts

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+ (for agents)

### Start Full Stack

```bash
cd monitoring-system

# Start all services
docker-compose up -d

# Check service health
docker-compose ps

# View logs
docker-compose logs -f
```

### Service Endpoints

| Service | URL | Description |
|---------|-----|-------------|
| HTTP Listener | http://localhost:3000 | Metric ingestion |
| TSDB-Write | http://localhost:8000 | Write API |
| TSDB-Read | http://localhost:8001 | Read API |
| RabbitMQ UI | http://localhost:15672 | Management (guest/guest) |
| Dashboard | http://localhost:8501 | Streamlit UI |

### Run Agent Locally

```bash
# Linux
./agents/agent-linux.sh -u http://localhost:3000 -i 5

# Python (Cross-platform)
python agents/agent.py --url http://localhost:3000 --interval 5

# Windows PowerShell
./agents/agent-windows.ps1 -Url http://localhost:3000 -Interval 5
```

## CQRS Pattern

### Write Path (TSDB-Write)
```plain
Agent → HTTP Listener → RabbitMQ → Consumer-Store → TSDB-Write
                                                      │
                                                      ▼
                                              publish(replication_event)
```

### Read Path (TSDB-Read)
```plain
TSDB-Write ──► replication.exchange ──► Consumer-Replicate ──► TSDB-Read
                                                                    │
                                                                    ▼
                                                              Dashboard
```

## Eventual Consistency

The system implements **eventual consistency**:

```plain
Write committed → [replication delay] → Read model updated
```

**Delay factors:**
- RabbitMQ queue latency
- Consumer processing time
- Batch flush interval

**Dashboard tolerance:**
- Polls TSDB-Read every 5-10 seconds
- Displays "slightly delayed" indicator
- No errors for stale data

## Invariants

```plain
┌─────────────────────────────────────────────┐
│ Idempotence = TRUE                          │
│ Delivery = AtLeastOnce                      │
│ Effect = ExactlyOnce                        │
│ Retry ≤ MAX_RETRIES                         │
│ DLQ = Active for poison messages            │
│ Circuit Breaker = Protects TSDB             │
│ Eventual Consistency = TRUE                 │
│ Dashboard Polling = TRUE (no push)          │
│ No Direct DB Access = TRUE (API only)       │
└─────────────────────────────────────────────┘
```

## Configuration

### Environment Variables

```bash
# HTTP Listener
HTTP_PORT=3000
RABBITMQ_URL=amqp://guest:guest@localhost:5672

# Consumer-Store
BATCH_SIZE=100
BATCH_FLUSH_INTERVAL_MS=50
DLQ_ENABLED=true

# TSDB
MAX_POINTS=1000000
TTL_SECONDS=86400

# Dashboard
TSDB_READ_URL=http://localhost:8001
REFRESH_INTERVAL=5
```

## API Reference

### Ingest Metrics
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

### Query Latest
```http
GET /api/v1/query/latest
```

### Query by Host
```http
GET /api/v1/query/host/{hostname}?start=...&end=...&agg=mean
```

### Query by Category
```http
GET /api/v1/query/category/{category}?fields=cpu,memory
```

## Monitoring & Observability

### Metrics
- `messages_consumed_total`
- `messages_acked_total`
- `messages_to_dlq_total`
- `tsdb_latency_ms`
- `batch_size`

### Logs
JSON structured logs with correlation IDs:
```json
{
  "timestamp": "2024-01-01T00:00:00Z",
  "level": "INFO",
  "message": "Batch processed",
  "batch_size": 100,
  "latency_ms": 45.3
}
```

## Testing

### Load Test
```bash
# High throughput test (λ_in > λ_out)
python -c "
import requests
import time
for i in range(10000):
    requests.post('http://localhost:3000/ingest/metrics', json={
        'hostname': f'server-{i%100}',
        'category': 'system',
        'timestamp': int(time.time()),
        'metrics': {'cpu': i/10000}
    })
"
```

### Failure Simulation
```bash
# Stop TSDB to test circuit breaker
docker-compose stop tsdb-write

# Watch consumer logs
docker-compose logs -f consumer-store

# Restart TSDB
docker-compose start tsdb-write
```

## Project Structure

```plain
monitoring-system/
├── agents/
│   ├── agent-linux.sh      # Bash agent
│   ├── agent.py            # Python agent
│   └── agent-windows.ps1   # PowerShell agent
├── consumer-store/         # Write path consumer
├── consumer-replicate/     # CQRS read builder
├── dashboard/
│   └── dashboard.py        # Streamlit app
├── http-listener/          # Producer service
├── infrastructure/
│   └── setup-rabbitmq.sh   # RabbitMQ setup
├── tsdb-write/             # TSDB write instance
├── tsdb-read/              # TSDB read instance
├── docker-compose.yml
└── README.md
```

## License

MIT
