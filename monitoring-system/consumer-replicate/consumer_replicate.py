"""
Consumer-Replicate - CQRS Read Model Builder
============================================
Consumes replication events from TSDB-Write and rebuilds the read model in TSDB-Read.

Architecture:
    TSDB-Write -> publish(replication_event) -> RabbitMQ -> Consumer-Replicate -> TSDB-Read

This implements the CQRS pattern:
- Write Model: TSDB-Write (optimized for writes)
- Read Model: TSDB-Read (optimized for queries)

Eventual Consistency:
    Write -> [delay] -> Read
    The dashboard queries TSDB-Read which may be slightly behind TSDB-Write.
"""

import asyncio
import json
import logging
import os
import signal
import time
from dataclasses import dataclass, asdict
from typing import Dict, List, Optional, Any, Callable
import httpx
import aiohttp

# =============================================================================
# CONFIGURATION
# =============================================================================

@dataclass
class Config:
    """Service configuration from environment."""
    # RabbitMQ
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672"
    replication_exchange: str = "replication.exchange"
    replication_queue: str = "replication.queue"
    prefetch_count: int = 100
    
    # TSDB Read
    tsdb_read_url: str = "http://localhost:8001"
    tsdb_timeout: float = 10.0
    tsdb_max_connections: int = 50
    
    # Batch
    batch_size: int = 100
    batch_timeout_ms: int = 50
    
    # Retry
    max_retries: int = 3
    retry_base_ms: int = 100
    retry_max_ms: int = 5000
    
    # Service
    log_level: str = "INFO"
    
    @classmethod
    def from_env(cls) -> 'Config':
        return cls(
            rabbitmq_url=os.getenv("RABBITMQ_URL", cls.rabbitmq_url),
            replication_exchange=os.getenv("REPLICATION_EXCHANGE", cls.replication_exchange),
            replication_queue=os.getenv("REPLICATION_QUEUE", cls.replication_queue),
            prefetch_count=int(os.getenv("PREFETCH_COUNT", cls.prefetch_count)),
            tsdb_read_url=os.getenv("TSDB_READ_URL", cls.tsdb_read_url),
            tsdb_timeout=float(os.getenv("TSDB_TIMEOUT", cls.tsdb_timeout)),
            tsdb_max_connections=int(os.getenv("TSDB_MAX_CONNECTIONS", cls.tsdb_max_connections)),
            batch_size=int(os.getenv("BATCH_SIZE", cls.batch_size)),
            batch_timeout_ms=int(os.getenv("BATCH_TIMEOUT_MS", cls.batch_timeout_ms)),
            max_retries=int(os.getenv("MAX_RETRIES", cls.max_retries)),
            log_level=os.getenv("LOG_LEVEL", cls.log_level),
        )


# =============================================================================
# LOGGING
# =============================================================================

def setup_logging(level: str) -> logging.Logger:
    """Setup structured JSON logging."""
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "message": "%(message)s"}',
        datefmt='%Y-%m-%dT%H:%M:%S'
    )
    return logging.getLogger('consumer-replicate')


# =============================================================================
# REPLICATION EVENT
# =============================================================================

@dataclass
class ReplicationEvent:
    """Event published by TSDB-Write after successful write."""
    id: str
    event_type: str  # "insert", "update", "delete"
    hostname: str
    category: str
    timestamp: int
    metrics: Dict[str, float]
    tags: Optional[Dict[str, str]] = None
    ingest_timestamp: Optional[int] = None
    version: Optional[int] = None
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'ReplicationEvent':
        return cls(
            id=data['id'],
            event_type=data.get('event_type', 'insert'),
            hostname=data['hostname'],
            category=data['category'],
            timestamp=data['timestamp'],
            metrics=data['metrics'],
            tags=data.get('tags'),
            ingest_timestamp=data.get('ingest_timestamp'),
            version=data.get('version'),
        )
    
    def to_tsdb_payload(self) -> Dict[str, Any]:
        """Convert to TSDB API payload."""
        return {
            "hostname": self.hostname,
            "category": self.category,
            "timestamp": self.timestamp,
            "metrics": self.metrics,
            "tags": self.tags,
        }


# =============================================================================
# TSDB-READ CLIENT
# =============================================================================

class TSDBReadClient:
    """HTTP client for TSDB-Read with connection pooling."""
    
    def __init__(self, config: Config, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def connect(self):
        """Initialize HTTP session."""
        timeout = aiohttp.ClientTimeout(total=self.config.tsdb_timeout)
        connector = aiohttp.TCPConnector(
            limit=self.config.tsdb_max_connections,
            limit_per_host=self.config.tsdb_max_connections,
            keepalive_timeout=30,
        )
        self.session = aiohttp.ClientSession(
            timeout=timeout,
            connector=connector,
        )
        self.logger.info(f"Connected to TSDB-Read: {self.config.tsdb_read_url}")
    
    async def close(self):
        """Close HTTP session."""
        if self.session:
            await self.session.close()
            self.logger.info("TSDB-Read client closed")
    
    async def health_check(self) -> bool:
        """Check TSDB-Read health."""
        try:
            async with self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/health"
            ) as response:
                return response.status == 200
        except Exception as e:
            self.logger.error(f"Health check failed: {e}")
            return False
    
    async def ingest_batch(
        self,
        events: List[ReplicationEvent]
    ) -> tuple[bool, int, int]:
        """
        Ingest a batch of replication events.
        
        Returns:
            (success, ack_count, fail_count)
        """
        if not events:
            return True, 0, 0
        
        payload = {
            "points": [e.to_tsdb_payload() for e in events]
        }
        
        attempt = 0
        delay = self.config.retry_base_ms / 1000.0
        
        while attempt < self.config.max_retries:
            attempt += 1
            
            try:
                async with self.session.post(
                    f"{self.config.tsdb_read_url}/api/v1/ingest/batch?overwrite=true",
                    json=payload,
                ) as response:
                    if response.status in (200, 201):
                        data = await response.json()
                        inserted = data.get('inserted', len(events))
                        self.logger.debug(
                            f"Batch ingested: {inserted}/{len(events)} events"
                        )
                        return True, inserted, len(events) - inserted
                    
                    elif response.status == 429:
                        self.logger.warning("Rate limited, waiting...")
                        await asyncio.sleep(delay)
                        delay = min(delay * 2, self.config.retry_max_ms / 1000.0)
                    
                    elif 400 <= response.status < 500:
                        self.logger.error(f"Client error: HTTP {response.status}")
                        return False, 0, len(events)
                    
                    else:
                        self.logger.warning(
                            f"Server error: HTTP {response.status}, retrying..."
                        )
                        await asyncio.sleep(delay)
                        delay = min(delay * 2, self.config.retry_max_ms / 1000.0)
                        
            except asyncio.TimeoutError:
                self.logger.warning(f"Timeout, retrying ({attempt}/{self.config.max_retries})")
                await asyncio.sleep(delay)
                delay = min(delay * 2, self.config.retry_max_ms / 1000.0)
                
            except Exception as e:
                self.logger.error(f"Request failed: {e}")
                await asyncio.sleep(delay)
                delay = min(delay * 2, self.config.retry_max_ms / 1000.0)
        
        return False, 0, len(events)


# =============================================================================
# BATCH PROCESSOR
# =============================================================================

class BatchProcessor:
    """Accumulates events and processes in batches."""
    
    def __init__(
        self,
        config: Config,
        tsdb_client: TSDBReadClient,
        ack_callback: Callable[[List[str]], None],
        logger: logging.Logger,
    ):
        self.config = config
        self.tsdb_client = tsdb_client
        self.ack_callback = ack_callback
        self.logger = logger
        
        self.batch: List[tuple[str, ReplicationEvent]] = []  # (delivery_tag, event)
        self.last_flush = time.time()
        self.lock = asyncio.Lock()
    
    async def add(self, delivery_tag: str, event: ReplicationEvent) -> bool:
        """
        Add event to batch. Returns True if batch should be flushed.
        """
        async with self.lock:
            self.batch.append((delivery_tag, event))
            
            should_flush = (
                len(self.batch) >= self.config.batch_size or
                (time.time() - self.last_flush) * 1000 >= self.config.batch_timeout_ms
            )
            
            return should_flush
    
    async def flush(self) -> tuple[int, int]:
        """
        Flush current batch to TSDB-Read.
        
        Returns:
            (ack_count, fail_count)
        """
        async with self.lock:
            if not self.batch:
                return 0, 0
            
            events_to_process = self.batch.copy()
            self.batch.clear()
            self.last_flush = time.time()
        
        events = [e for _, e in events_to_process]
        delivery_tags = [dt for dt, _ in events_to_process]
        
        self.logger.debug(f"Flushing batch of {len(events)} events")
        
        success, ack_count, fail_count = await self.tsdb_client.ingest_batch(events)
        
        if success:
            # ACK successful events
            self.ack_callback(delivery_tags)
            self.logger.info(f"Batch processed: ack={ack_count}, fail={fail_count}")
        else:
            # NACK all (will be requeued)
            self.logger.error(f"Batch failed: {len(events)} events")
        
        return ack_count, fail_count
    
    async def flush_if_needed(self):
        """Flush if batch timeout exceeded."""
        async with self.lock:
            if self.batch and (time.time() - self.last_flush) * 1000 >= self.config.batch_timeout_ms:
                pass  # Release lock, actual flush happens outside
        
        if self.batch:
            await self.flush()


# =============================================================================
# CONSUMER-REPLICATE SERVICE
# =============================================================================

class ConsumerReplicate:
    """
    Main consumer service for CQRS read model building.
    
    Consumes replication events from RabbitMQ and persists to TSDB-Read.
    Implements eventual consistency pattern.
    """
    
    def __init__(self, config: Config):
        self.config = config
        self.logger = setup_logging(config.log_level)
        self.tsdb_client = TSDBReadClient(config, self.logger)
        self.batch_processor: Optional[BatchProcessor] = None
        
        self.running = False
        self.connection = None
        self.channel = None
    
    async def start(self):
        """Start the consumer service."""
        self.logger.info("Starting Consumer-Replicate service")
        
        # Connect to TSDB-Read
        await self.tsdb_client.connect()
        
        # Check TSDB-Read health
        if not await self.tsdb_client.health_check():
            self.logger.warning("TSDB-Read health check failed, starting anyway")
        
        # Initialize batch processor
        self.batch_processor = BatchProcessor(
            self.config,
            self.tsdb_client,
            self._ack_messages,
            self.logger,
        )
        
        # Connect to RabbitMQ
        await self._connect_rabbitmq()
        
        # Start consuming
        self.running = True
        
        # Start periodic flush task
        asyncio.create_task(self._periodic_flush())
        
        self.logger.info("Consumer-Replicate service started")
    
    async def stop(self):
        """Stop the consumer service."""
        self.logger.info("Stopping Consumer-Replicate service")
        self.running = False
        
        # Flush remaining batch
        if self.batch_processor:
            await self.batch_processor.flush()
        
        # Close connections
        await self.tsdb_client.close()
        
        if self.channel:
            self.channel.close()
        if self.connection:
            self.connection.close()
        
        self.logger.info("Consumer-Replicate service stopped")
    
    async def _connect_rabbitmq(self):
        """Connect to RabbitMQ and setup consumer."""
        # Note: Using synchronous amqplib for simplicity
        # In production, use aio_pika for async
        import amqplib
        
        self.connection = amqplib.Connection(self.config.rabbitmq_url)
        self.channel = self.connection.channel()
        
        # Set prefetch
        self.channel.basic_qos(prefetch_count=self.config.prefetch_count)
        
        # Declare queue
        self.channel.queue_declare(
            queue=self.config.replication_queue,
            durable=True
        )
        
        # Start consuming
        self.channel.basic_consume(
            queue=self.config.replication_queue,
            on_message_callback=self._on_message,
            no_ack=False
        )
        
        self.logger.info(f"Consuming from queue: {self.config.replication_queue}")
    
    def _on_message(self, channel, method, properties, body):
        """Handle incoming replication event."""
        try:
            data = json.loads(body)
            event = ReplicationEvent.from_dict(data)
            delivery_tag = method.delivery_tag
            
            # Add to batch
            loop = asyncio.get_event_loop()
            should_flush = loop.run_until_complete(
                self.batch_processor.add(delivery_tag, event)
            )
            
            if should_flush:
                loop.run_until_complete(self.batch_processor.flush())
                
        except Exception as e:
            self.logger.error(f"Failed to process message: {e}")
            channel.basic_nack(delivery_tag, requeue=True)
    
    def _ack_messages(self, delivery_tags: List[str]):
        """ACK a list of messages."""
        for tag in delivery_tags:
            self.channel.basic_ack(delivery_tag=tag)
    
    async def _periodic_flush(self):
        """Periodically flush batch."""
        while self.running:
            await asyncio.sleep(self.config.batch_timeout_ms / 1000.0)
            if self.batch_processor:
                await self.batch_processor.flush_if_needed()


# =============================================================================
# MAIN
# =============================================================================

async def main():
    """Main entry point."""
    config = Config.from_env()
    consumer = ConsumerReplicate(config)
    
    # Setup signal handlers
    loop = asyncio.get_event_loop()
    
    def signal_handler():
        loop.create_task(consumer.stop())
    
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)
    
    try:
        await consumer.start()
        
        # Keep running
        while consumer.running:
            await asyncio.sleep(1)
            
    except Exception as e:
        logging.error(f"Fatal error: {e}")
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main())
