#!/usr/bin/env python3
"""
Collection Agent - Cross-Platform (Python)
==========================================
Collects system metrics and sends to HTTP Listener.
Supports: CPU, Memory, Disk, Network

Usage:
    python agent.py --url http://localhost:3000 --interval 5
"""

import argparse
import json
import logging
import os
import platform
import socket
import sys
import time
from dataclasses import dataclass, asdict
from typing import Dict, Any, Optional
import signal

# Try to import psutil (required)
try:
    import psutil
except ImportError:
    print("Error: psutil is required. Install with: pip install psutil")
    sys.exit(1)

# Try to import requests (required)
try:
    import requests
except ImportError:
    print("Error: requests is required. Install with: pip install requests")
    sys.exit(1)

# =============================================================================
# CONFIGURATION
# =============================================================================

@dataclass
class AgentConfig:
    """Agent configuration."""
    http_url: str = "http://localhost:3000"
    interval: float = 5.0
    hostname: Optional[str] = None
    category: str = "system"
    max_retries: int = 3
    retry_base_ms: int = 100
    retry_max_ms: int = 5000
    timeout: float = 10.0
    verbose: bool = False

    def __post_init__(self):
        if self.hostname is None:
            self.hostname = socket.gethostname().split('.')[0]


# =============================================================================
# LOGGING
# =============================================================================

def setup_logging(verbose: bool) -> logging.Logger:
    """Setup logging configuration."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format='[%(asctime)s] %(levelname)s: %(message)s',
        datefmt='%Y-%m-%dT%H:%M:%S'
    )
    return logging.getLogger('agent')


# =============================================================================
# METRIC COLLECTOR
# =============================================================================

class MetricCollector:
    """Collects system metrics using psutil."""
    
    def __init__(self):
        self._prev_net_io = psutil.net_io_counters()
        self._prev_net_time = time.time()
        
        # Detect OS
        self.os_type = platform.system().lower()
    
    def collect_cpu(self) -> float:
        """Get CPU usage percentage (0-1 scale)."""
        return psutil.cpu_percent(interval=0.1) / 100.0
    
    def collect_memory(self) -> float:
        """Get memory usage percentage (0-1 scale)."""
        return psutil.virtual_memory().percent / 100.0
    
    def collect_disk(self) -> float:
        """Get disk usage percentage for root (0-1 scale)."""
        if self.os_type == 'windows':
            disk = psutil.disk_usage('C:\\')
        else:
            disk = psutil.disk_usage('/')
        return disk.percent / 100.0
    
    def collect_network(self) -> Dict[str, float]:
        """Get network I/O rates (bytes/sec)."""
        current_io = psutil.net_io_counters()
        current_time = time.time()
        
        time_diff = current_time - self._prev_net_time
        
        if time_diff > 0:
            rx_rate = (current_io.bytes_recv - self._prev_net_io.bytes_recv) / time_diff
            tx_rate = (current_io.bytes_sent - self._prev_net_io.bytes_sent) / time_diff
        else:
            rx_rate = 0.0
            tx_rate = 0.0
        
        self._prev_net_io = current_io
        self._prev_net_time = current_time
        
        return {
            "network_rx_bytes_sec": rx_rate,
            "network_tx_bytes_sec": tx_rate,
        }
    
    def collect_load_avg(self) -> float:
        """Get system load average (1 minute)."""
        try:
            if self.os_type in ('linux', 'darwin'):
                return os.getloadavg()[0]
            else:
                # Windows doesn't have load average
                return psutil.cpu_percent() / 100.0
        except (AttributeError, OSError):
            return 0.0
    
    def collect_uptime(self) -> float:
        """Get system uptime in seconds."""
        return time.time() - psutil.boot_time()
    
    def collect_process_count(self) -> int:
        """Get number of running processes."""
        return len(psutil.pids())
    
    def collect_all(self) -> Dict[str, float]:
        """Collect all metrics."""
        metrics = {
            "cpu": self.collect_cpu(),
            "memory": self.collect_memory(),
            "disk": self.collect_disk(),
            "load_avg": self.collect_load_avg(),
            "uptime_seconds": self.collect_uptime(),
            "process_count": float(self.collect_process_count()),
        }
        
        # Add network metrics
        metrics.update(self.collect_network())
        
        return metrics


# =============================================================================
# HTTP SENDER
# =============================================================================

class MetricSender:
    """Sends metrics to HTTP Listener with retry logic."""
    
    def __init__(self, config: AgentConfig, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.session = requests.Session()
        self.session.headers.update({
            'Content-Type': 'application/json',
            'User-Agent': f'monitoring-agent-python/{platform.python_version()}'
        })
    
    def _calculate_backoff(self, attempt: int) -> float:
        """Calculate exponential backoff delay."""
        delay = self.config.retry_base_ms * (2 ** attempt) / 1000.0
        return min(delay, self.config.retry_max_ms / 1000.0)
    
    def send(self, payload: Dict[str, Any]) -> bool:
        """Send metrics with retry logic."""
        url = f"{self.config.http_url}/ingest/metrics"
        
        for attempt in range(self.config.max_retries):
            try:
                self.logger.debug(f"Sending metrics (attempt {attempt + 1}/{self.config.max_retries})")
                
                response = self.session.post(
                    url,
                    json=payload,
                    timeout=self.config.timeout
                )
                
                if 200 <= response.status_code < 300:
                    self.logger.debug(f"Success: HTTP {response.status_code}")
                    return True
                
                elif response.status_code == 429:
                    # Rate limited
                    delay = self._calculate_backoff(attempt)
                    self.logger.warning(f"Rate limited (429), waiting {delay:.2f}s")
                    time.sleep(delay)
                
                elif 400 <= response.status_code < 500:
                    # Client error - don't retry
                    self.logger.error(f"Client error: HTTP {response.status_code}")
                    return False
                
                else:
                    # Server error - retry
                    delay = self._calculate_backoff(attempt)
                    self.logger.warning(f"Server error: HTTP {response.status_code}, retrying in {delay:.2f}s")
                    time.sleep(delay)
                    
            except requests.exceptions.Timeout:
                delay = self._calculate_backoff(attempt)
                self.logger.warning(f"Request timeout, retrying in {delay:.2f}s")
                time.sleep(delay)
                
            except requests.exceptions.ConnectionError as e:
                delay = self._calculate_backoff(attempt)
                self.logger.warning(f"Connection error: {e}, retrying in {delay:.2f}s")
                time.sleep(delay)
                
            except Exception as e:
                self.logger.error(f"Unexpected error: {e}")
                return False
        
        self.logger.error(f"Failed after {self.config.max_retries} attempts")
        return False
    
    def close(self):
        """Close the session."""
        self.session.close()


# =============================================================================
# AGENT
# =============================================================================

class CollectionAgent:
    """Main agent class."""
    
    def __init__(self, config: AgentConfig):
        self.config = config
        self.logger = setup_logging(config.verbose)
        self.collector = MetricCollector()
        self.sender = MetricSender(config, self.logger)
        self._shutdown = False
        
        # Setup signal handlers
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        self.logger.info(f"Received signal {signum}, shutting down...")
        self._shutdown = True
    
    def _build_payload(self, metrics: Dict[str, float]) -> Dict[str, Any]:
        """Build the metric payload."""
        return {
            "hostname": self.config.hostname,
            "category": self.config.category,
            "timestamp": int(time.time()),
            "metrics": metrics,
            "tags": {
                "os": platform.system().lower(),
                "agent": "python",
                "python_version": platform.python_version(),
                "collection_interval": str(self.config.interval),
            }
        }
    
    def run(self):
        """Main agent loop."""
        self.logger.info("Starting Python Collection Agent")
        self.logger.info(f"HTTP URL: {self.config.http_url}")
        self.logger.info(f"Interval: {self.config.interval}s")
        self.logger.info(f"Hostname: {self.config.hostname}")
        self.logger.info(f"Category: {self.config.category}")
        
        consecutive_failures = 0
        max_consecutive_failures = 10
        
        while not self._shutdown:
            try:
                # Collect metrics
                metrics = self.collector.collect_all()
                self.logger.debug(f"Collected metrics: {metrics}")
                
                # Build payload
                payload = self._build_payload(metrics)
                
                # Send
                success = self.sender.send(payload)
                
                if success:
                    consecutive_failures = 0
                else:
                    consecutive_failures += 1
                    if consecutive_failures >= max_consecutive_failures:
                        self.logger.error(
                            f"Too many consecutive failures ({consecutive_failures}), "
                            "increasing interval"
                        )
                        # Increase interval temporarily
                        time.sleep(self.config.interval * 2)
                        consecutive_failures = 0
                
            except Exception as e:
                self.logger.error(f"Error in collection loop: {e}")
            
            # Wait for next collection
            if not self._shutdown:
                time.sleep(self.config.interval)
        
        # Cleanup
        self.sender.close()
        self.logger.info("Agent stopped")


# =============================================================================
# MAIN
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description='Collection Agent - System Metrics Collector'
    )
    parser.add_argument(
        '-u', '--url',
        default='http://localhost:3000',
        help='HTTP Listener URL (default: http://localhost:3000)'
    )
    parser.add_argument(
        '-i', '--interval',
        type=float,
        default=5.0,
        help='Collection interval in seconds (default: 5)'
    )
    parser.add_argument(
        '-H', '--hostname',
        help='Override hostname'
    )
    parser.add_argument(
        '-c', '--category',
        default='system',
        help='Metric category (default: system)'
    )
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Verbose output'
    )
    parser.add_argument(
        '--max-retries',
        type=int,
        default=3,
        help='Maximum retry attempts (default: 3)'
    )
    
    args = parser.parse_args()
    
    config = AgentConfig(
        http_url=args.url,
        interval=args.interval,
        hostname=args.hostname,
        category=args.category,
        verbose=args.verbose,
        max_retries=args.max_retries,
    )
    
    agent = CollectionAgent(config)
    agent.run()


if __name__ == '__main__':
    main()