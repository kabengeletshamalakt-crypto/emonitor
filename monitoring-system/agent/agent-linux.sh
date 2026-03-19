#!/bin/bash
#===============================================================================
# Collection Agent - Linux (Bash)
#===============================================================================
# Collects system metrics and sends to HTTP Listener
# Supports: CPU, Memory, Disk, Network
#
# Usage: ./agent-linux.sh [OPTIONS]
# Options:
#   -u, --url URL           HTTP Listener URL (default: http://localhost:3000)
#   -i, --interval SECONDS  Collection interval (default: 5)
#   -H, --hostname NAME     Override hostname
#   -c, --category CAT      Metric category (default: system)
#   -v, --verbose           Verbose output
#===============================================================================

set -euo pipefail

# Configuration
HTTP_URL="${HTTP_URL:-http://localhost:3000}"
INTERVAL="${INTERVAL:-5}"
HOSTNAME="${HOSTNAME:-$(hostname -s)}"
CATEGORY="${CATEGORY:-system}"
VERBOSE="${VERBOSE:-false}"
MAX_RETRIES=3
RETRY_BASE_MS=100

# Logging
log() {
    if [[ "$VERBOSE" == "true" ]]; then
        echo "[$(date -Iseconds)] $1"
    fi
}

log_error() {
    echo "[$(date -Iseconds)] ERROR: $1" >&2
}

# =============================================================================
# METRIC COLLECTION FUNCTIONS
# =============================================================================

collect_cpu() {
    # Get CPU usage percentage (user + system)
    # Using /proc/stat for accurate measurement
    local cpu_line
    cpu_line=$(head -1 /proc/stat)
    
    read -ra cpu_values <<< "$cpu_line"
    local user=${cpu_values[1]}
    local nice=${cpu_values[2]}
    local system=${cpu_values[3]}
    local idle=${cpu_values[4]}
    local iowait=${cpu_values[5]:-0}
    
    local total=$((user + nice + system + idle + iowait))
    local used=$((user + nice + system))
    
    if [[ $total -gt 0 ]]; then
        echo "scale=4; $used / $total" | bc -l
    else
        echo "0"
    fi
}

collect_memory() {
    # Get memory usage percentage
    local mem_info
    mem_info=$(free -b | grep "^Mem:")
    
    read -ra mem_values <<< "$mem_info"
    local total=${mem_values[1]}
    local used=${mem_values[2]}
    local available=${mem_values[6]:-${mem_values[3]}}
    
    if [[ $total -gt 0 ]]; then
        echo "scale=2; ($used / $total) * 100" | bc -l
    else
        echo "0"
    fi
}

collect_disk() {
    # Get root filesystem usage percentage
    local disk_info
    disk_info=$(df -B1 / | tail -1)
    
    read -ra disk_values <<< "$disk_info"
    local total=${disk_values[1]}
    local used=${disk_values[2]}
    
    if [[ $total -gt 0 ]]; then
        echo "scale=4; $used / $total" | bc -l
    else
        echo "0"
    fi
}

collect_network() {
    # Get network I/O rates (bytes/sec since last measurement)
    local net_file="/tmp/agent_network_prev"
    local now=$(date +%s)
    
    # Read current counters
    local rx_bytes tx_bytes
    rx_bytes=$(cat /sys/class/net/*/statistics/rx_bytes 2>/dev/null | awk '{sum+=$1} END {print sum}')
    tx_bytes=$(cat /sys/class/net/*/statistics/tx_bytes 2>/dev/null | awk '{sum+=$1} END {print sum}')
    
    if [[ -f "$net_file" ]]; then
        # Read previous values
        local prev_time prev_rx prev_tx
        read -r prev_time prev_rx prev_tx < "$net_file"
        
        local time_diff=$((now - prev_time))
        
        if [[ $time_diff -gt 0 ]]; then
            local rx_rate=$(( (rx_bytes - prev_rx) / time_diff ))
            local tx_rate=$(( (tx_bytes - prev_tx) / time_diff ))
            
            # Store current values
            echo "$now $rx_bytes $tx_bytes" > "$net_file"
            
            # Return as JSON-like string
            echo "$rx_rate $tx_rate"
            return
        fi
    fi
    
    # Store current values for next calculation
    echo "$now $rx_bytes $tx_bytes" > "$net_file"
    echo "0 0"
}

collect_load_avg() {
    # Get load average (1 minute)
    local load
    load=$(cut -d' ' -f1 /proc/loadavg)
    echo "$load"
}

collect_uptime() {
    # Get system uptime in seconds
    local uptime
    uptime=$(cat /proc/uptime | cut -d' ' -f1 | cut -d'.' -f1)
    echo "$uptime"
}

# =============================================================================
# HTTP SEND FUNCTION WITH RETRY
# =============================================================================

send_metrics() {
    local payload="$1"
    local attempt=1
    local delay=$RETRY_BASE_MS
    local max_delay=5000
    
    while [[ $attempt -le $MAX_RETRIES ]]; do
        log "Sending metrics (attempt $attempt/$MAX_RETRIES)..."
        
        local response
        local http_code
        
        response=$(curl -s -w "\n%{http_code}" \
            -X POST \
            -H "Content-Type: application/json" \
            -d "$payload" \
            --connect-timeout 5 \
            --max-time 10 \
            "${HTTP_URL}/ingest/metrics" 2>&1)
        
        http_code=$(echo "$response" | tail -1)
        response=$(echo "$response" | sed '$d')
        
        case "$http_code" in
            2*)
                log "Success: HTTP $http_code"
                return 0
                ;;
            429)
                log_error "Rate limited (429), waiting..."
                sleep $((delay / 1000))
                delay=$((delay * 2))
                if [[ $delay -gt $max_delay ]]; then
                    delay=$max_delay
                fi
                ;;
            4*)
                log_error "Client error: HTTP $http_code - not retrying"
                return 1
                ;;
            5*)
                log_error "Server error: HTTP $http_code - retrying..."
                sleep $((delay / 1000))
                delay=$((delay * 2))
                if [[ $delay -gt $max_delay ]]; then
                    delay=$max_delay
                fi
                ;;
            *)
                log_error "Unknown response: HTTP $http_code"
                sleep $((delay / 1000))
                ;;
        esac
        
        ((attempt++))
    done
    
    log_error "Failed after $MAX_RETRIES attempts"
    return 1
}

# =============================================================================
# MAIN LOOP
# =============================================================================

collect_and_send() {
    local timestamp=$(date +%s)
    
    # Collect all metrics
    local cpu_usage memory_usage disk_usage load_avg uptime_seconds
    cpu_usage=$(collect_cpu)
    memory_usage=$(collect_memory)
    disk_usage=$(collect_disk)
    load_avg=$(collect_load_avg)
    uptime_seconds=$(collect_uptime)
    
    # Collect network (returns two values)
    local network_stats
    network_stats=$(collect_network)
    local rx_rate tx_rate
    read -r rx_rate tx_rate <<< "$network_stats"
    
    # Build JSON payload
    local payload=$(cat <<EOF
{
    "hostname": "$HOSTNAME",
    "category": "$CATEGORY",
    "timestamp": $timestamp,
    "metrics": {
        "cpu": $cpu_usage,
        "memory": $memory_usage,
        "disk": $disk_usage,
        "load_avg": $load_avg,
        "uptime_seconds": $uptime_seconds,
        "network_rx_bytes_sec": $rx_rate,
        "network_tx_bytes_sec": $tx_rate
    },
    "tags": {
        "os": "linux",
        "agent": "bash",
        "collection_interval": "$INTERVAL"
    }
}
EOF
)
    
    log "Payload: $payload"
    
    # Send to HTTP listener
    send_metrics "$payload"
}

# =============================================================================
# SIGNAL HANDLING
# =============================================================================

shutdown=0

cleanup() {
    log "Received shutdown signal, exiting..."
    shutdown=1
}

trap cleanup SIGTERM SIGINT

# =============================================================================
# MAIN
# =============================================================================

main() {
    log "Starting Linux Collection Agent"
    log "HTTP URL: $HTTP_URL"
    log "Interval: ${INTERVAL}s"
    log "Hostname: $HOSTNAME"
    log "Category: $CATEGORY"
    
    while [[ $shutdown -eq 0 ]]; do
        collect_and_send
        sleep "$INTERVAL"
    done
    
    log "Agent stopped"
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -u|--url)
            HTTP_URL="$2"
            shift 2
            ;;
        -i|--interval)
            INTERVAL="$2"
            shift 2
            ;;
        -H|--hostname)
            HOSTNAME="$2"
            shift 2
            ;;
        -c|--category)
            CATEGORY="$2"
            shift 2
            ;;
        -v|--verbose)
            VERBOSE="true"
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -u, --url URL           HTTP Listener URL (default: http://localhost:3000)"
            echo "  -i, --interval SECONDS  Collection interval (default: 5)"
            echo "  -H, --hostname NAME     Override hostname"
            echo "  -c, --category CAT      Metric category (default: system)"
            echo "  -v, --verbose           Verbose output"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
done

main