#!/bin/bash
#===============================================================================
# RabbitMQ Infrastructure Setup
#===============================================================================
# Creates all exchanges, queues, and bindings for the monitoring pipeline.
#
# Architecture:
#   metrics.exchange -> metrics.queue -> consumer-store -> tsdb-write
#                                                   -> replication.exchange -> consumer-replicate -> tsdb-read
#
# Usage: ./setup-rabbitmq.sh [rabbitmq-host]
#===============================================================================

set -euo pipefail

RABBITMQ_HOST="${1:-localhost}"
RABBITMQ_USER="${RABBITMQ_USER:-guest}"
RABBITMQ_PASS="${RABBITMQ_PASS:-guest}"
RABBITMQ_VHOST="${RABBITMQ_VHOST:-/}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# RabbitMQ management API base URL
API_URL="http://${RABBITMQ_HOST}:15672/api"

# Auth header
AUTH=$(echo -n "${RABBITMQ_USER}:${RABBITMQ_PASS}" | base64)

# HTTP request helper
rabbitmq_api() {
    local method="$1"
    local endpoint="$2"
    local data="${3:-}"
    
    local curl_args=(
        -s
        -X "$method"
        -H "Authorization: Basic ${AUTH}"
        -H "Content-Type: application/json"
    )
    
    if [[ -n "$data" ]]; then
        curl_args+=(-d "$data")
    fi
    
    curl "${curl_args[@]}" "${API_URL}${endpoint}"
}

# =============================================================================
# EXCHANGES
# =============================================================================

create_exchange() {
    local name="$1"
    local type="${2:-topic}"
    local durable="${3:-true}"
    
    log_info "Creating exchange: $name (type=$type, durable=$durable)"
    
    rabbitmq_api PUT "/exchanges/${RABBITMQ_VHOST}/${name}" "{
        \"type\": \"${type}\",
        \"durable\": ${durable},
        \"auto_delete\": false,
        \"internal\": false,
        \"arguments\": {}
    }"
}

# =============================================================================
# QUEUES
# =============================================================================

create_queue() {
    local name="$1"
    local durable="${2:-true}"
    local dlq="${3:-}"
    
    local arguments="{}"
    
    if [[ -n "$dlq" ]]; then
        arguments="{
            \"x-dead-letter-exchange\": \"${dlq}\",
            \"x-dead-letter-routing-key\": \"${name}.dlq\"
        }"
    fi
    
    log_info "Creating queue: $name (durable=$durable)"
    
    rabbitmq_api PUT "/queues/${RABBITMQ_VHOST}/${name}" "{
        \"durable\": ${durable},
        \"auto_delete\": false,
        \"arguments\": ${arguments}
    }"
}

# =============================================================================
# BINDINGS
# =============================================================================

create_binding() {
    local exchange="$1"
    local queue="$2"
    local routing_key="${3:-#}"
    
    log_info "Binding: $exchange -> $queue (routing_key=$routing_key)"
    
    rabbitmq_api POST "/bindings/${RABBITMQ_VHOST}/e/${exchange}/q/${queue}" "{
        \"routing_key\": \"${routing_key}\",
        \"arguments\": {}
    }"
}

create_exchange_binding() {
    local source_exchange="$1"
    local dest_exchange="$2"
    local routing_key="${3:-#}"
    
    log_info "Exchange binding: $source_exchange -> $dest_exchange (routing_key=$routing_key)"
    
    rabbitmq_api POST "/bindings/${RABBITMQ_VHOST}/e/${source_exchange}/e/${dest_exchange}" "{
        \"routing_key\": \"${routing_key}\",
        \"arguments\": {}
    }"
}

# =============================================================================
# POLICIES
# =============================================================================

create_policy() {
    local name="$1"
    local pattern="$2"
    local definition="$3"
    local priority="${4:-0}"
    
    log_info "Creating policy: $name (pattern=$pattern)"
    
    rabbitmq_api PUT "/policies/${RABBITMQ_VHOST}/${name}" "{
        \"pattern\": \"${pattern}\",
        \"definition\": ${definition},
        \"priority\": ${priority},
        \"apply-to\": \"queues\"
    }"
}

# =============================================================================
# MAIN SETUP
# =============================================================================

main() {
    log_info "Setting up RabbitMQ infrastructure on ${RABBITMQ_HOST}"
    
    # Wait for RabbitMQ to be ready
    log_info "Waiting for RabbitMQ to be ready..."
    for i in {1..30}; do
        if rabbitmq_api GET "/overview" > /dev/null 2>&1; then
            log_info "RabbitMQ is ready"
            break
        fi
        if [[ $i -eq 30 ]]; then
            log_error "RabbitMQ not ready after 30 seconds"
            exit 1
        fi
        sleep 1
    done
    
    # ==========================================================================
    # MAIN PIPELINE
    # ==========================================================================
    
    # 1. Main metrics exchange
    create_exchange "metrics.exchange" "topic"
    
    # 2. Main metrics queue (for consumer-store)
    create_queue "metrics.queue" "true" "metrics.dlq.exchange"
    create_binding "metrics.exchange" "metrics.queue" "metrics.#"
    
    # ==========================================================================
    # DEAD LETTER QUEUE
    # ==========================================================================
    
    create_exchange "metrics.dlq.exchange" "topic"
    create_queue "metrics.dlq.queue" "true"
    create_binding "metrics.dlq.exchange" "metrics.dlq.queue" "#"
    
    # ==========================================================================
    # REPLICATION PIPELINE
    # ==========================================================================
    
    # 3. Replication exchange (events from TSDB Write)
    create_exchange "replication.exchange" "fanout"
    
    # 4. Replication queue (for consumer-replicate)
    create_queue "replication.queue" "true"
    create_binding "replication.exchange" "replication.queue"
    
    # ==========================================================================
    # POLICIES
    # ==========================================================================
    
    # TTL policy for main queue (optional - messages expire after 24h)
    create_policy "metrics-ttl" "^metrics\\.queue$" '{"message-ttl": 86400000}'
    
    # Queue length limit (optional - prevent unbounded growth)
    create_policy "metrics-max-length" "^metrics\\.queue$" '{"max-length": 1000000, "overflow": "reject-publish-dlx}'
    
    log_info "RabbitMQ infrastructure setup complete!"
    log_info ""
    log_info "Exchanges:"
    log_info "  - metrics.exchange (topic) - Main metrics ingestion"
    log_info "  - metrics.dlq.exchange (topic) - Dead letter queue"
    log_info "  - replication.exchange (fanout) - CQRS replication events"
    log_info ""
    log_info "Queues:"
    log_info "  - metrics.queue - Consumer-Store (WRITE path)"
    log_info "  - metrics.dlq.queue - Dead Letter Queue"
    log_info "  - replication.queue - Consumer-Replicate (READ model builder)"
}

main "$@"