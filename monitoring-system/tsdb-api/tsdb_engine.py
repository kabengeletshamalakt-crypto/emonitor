"""
Time-Series Database Engine - In-Memory Implementation
======================================================

Architecture: Multi-dimensional indexing with O(log n) query complexity
Features: TTL, Aggregations, Downsampling, Backpressure, Pagination

Key = (hostname, category, timestamp)
Store = {Key: (MetricPoint, version)}

Indexes:
- by_host: {hostname: SortedList[timestamp]}
- by_category: {category: {hostname: SortedList[timestamp]}}
- by_time: SortedList[(timestamp, Key)]
- latest: {(hostname, category): Key}
"""

from __future__ import annotations
import time
import bisect
import threading
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Tuple, Optional, Set, Any, Callable
from enum import Enum
from collections import defaultdict
from functools import wraps
import weakref

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# =============================================================================
# EXCEPTIONS
# =============================================================================

class TSDBError(Exception):
    """Base exception for TSDB operations."""
    pass


class DuplicateKeyError(TSDBError):
    """Raised when attempting to overwrite with reject policy."""
    pass


class MemoryLimitExceeded(TSDBError):
    """Raised when backpressure threshold is exceeded."""
    pass


class InvalidTimestampError(TSDBError):
    """Raised for timestamp validation failures."""
    pass


class InvalidMetricError(TSDBError):
    """Raised for metric validation failures."""
    pass


# =============================================================================
# CONFIGURATION
# =============================================================================

@dataclass
class TSDBConfig:
    """Configuration for the Time-Series Database Engine."""
    
    # Memory limits
    max_points: int = 1_000_000  # Maximum number of points
    max_hosts: int = 10_000  # Maximum distinct hosts
    max_categories: int = 1_000  # Maximum distinct categories
    max_metrics_per_point: int = 50  # Maximum metrics per point
    max_hostname_length: int = 256
    max_category_length: int = 128
    max_metric_key_length: int = 64
    
    # TTL configuration
    ttl_seconds: int = 86400  # 24 hours default TTL
    ttl_purge_interval: int = 60  # Purge every 60 seconds
    ttl_lazy_purge_ratio: float = 0.1  # Purge 10% during ingestion when threshold exceeded
    
    # Backpressure
    backpressure_threshold: float = 0.9  # 90% of max_points
    eviction_policy: str = "fifo"  # "fifo" or "lru"
    
    # Versioning
    versioning_mode: str = "overwrite"  # "overwrite", "reject", or "versioned"
    max_versions_per_key: int = 10
    
    # Validation
    enforce_monotonic_timestamps: bool = False  # Per (host, category) pair
    min_timestamp: int = 946684800  # Year 2000
    max_timestamp: int = 4102444800  # Year 2100


# =============================================================================
# CORE DATA STRUCTURES
# =============================================================================

@dataclass
class MetricPoint:
    """Represents a single metric data point."""
    hostname: str
    category: str
    timestamp: int
    metrics: Dict[str, float]
    tags: Optional[Dict[str, str]] = None
    
    def to_dict(self) -> Dict[str, Any]:
        result = {
            "hostname": self.hostname,
            "category": self.category,
            "timestamp": self.timestamp,
            "metrics": self.metrics.copy()
        }
        if self.tags:
            result["tags"] = self.tags.copy()
        return result


@dataclass
class VersionedPoint:
    """A metric point with version information."""
    point: MetricPoint
    version: int = 1
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    access_count: int = 0  # For LRU eviction


# =============================================================================
# SORTED LIST IMPLEMENTATION (Optimized for bisect operations)
# =============================================================================

class TimeIndex:
    """
    Maintains a sorted list of timestamps with O(log n) insert and query.
    Uses bisect for efficient operations.
    """
    
    def __init__(self):
        self._timestamps: List[int] = []
        self._keys: List[Tuple[str, str, int]] = []  # (hostname, category, timestamp)
        self._lock = threading.RLock()
    
    def insert(self, timestamp: int, key: Tuple[str, str, int]) -> bool:
        """
        Insert a timestamp-key pair. Returns True if inserted, False if duplicate.
        O(log n) complexity.
        """
        with self._lock:
            idx = bisect.bisect_left(self._timestamps, timestamp)
            
            # Check for duplicate at same position
            if idx < len(self._timestamps) and self._timestamps[idx] == timestamp:
                # Check if key already exists at this timestamp
                start_idx = idx
                while start_idx < len(self._timestamps) and self._timestamps[start_idx] == timestamp:
                    if self._keys[start_idx] == key:
                        return False  # Duplicate
                    start_idx += 1
                # Insert at the found position
                self._timestamps.insert(idx, timestamp)
                self._keys.insert(idx, key)
            else:
                self._timestamps.insert(idx, timestamp)
                self._keys.insert(idx, key)
            return True
    
    def remove(self, timestamp: int, key: Tuple[str, str, int]) -> bool:
        """Remove a timestamp-key pair. O(log n + k) complexity."""
        with self._lock:
            idx = bisect.bisect_left(self._timestamps, timestamp)
            while idx < len(self._timestamps) and self._timestamps[idx] == timestamp:
                if self._keys[idx] == key:
                    self._timestamps.pop(idx)
                    self._keys.pop(idx)
                    return True
                idx += 1
            return False
    
    def query_range(self, start: Optional[int], end: Optional[int]) -> List[Tuple[str, str, int]]:
        """
        Query keys within a time range [start, end].
        O(log n + k) complexity where k is result size.
        """
        with self._lock:
            if not self._timestamps:
                return []
            
            # Find start index
            if start is not None:
                start_idx = bisect.bisect_left(self._timestamps, start)
            else:
                start_idx = 0
            
            # Find end index
            if end is not None:
                end_idx = bisect.bisect_right(self._timestamps, end)
            else:
                end_idx = len(self._timestamps)
            
            return self._keys[start_idx:end_idx]
    
    def query_range_with_timestamps(
        self, start: Optional[int], end: Optional[int]
    ) -> List[Tuple[int, Tuple[str, str, int]]]:
        """Query (timestamp, key) pairs within a time range."""
        with self._lock:
            if not self._timestamps:
                return []
            
            if start is not None:
                start_idx = bisect.bisect_left(self._timestamps, start)
            else:
                start_idx = 0
            
            if end is not None:
                end_idx = bisect.bisect_right(self._timestamps, end)
            else:
                end_idx = len(self._timestamps)
            
            return list(zip(self._timestamps[start_idx:end_idx], self._keys[start_idx:end_idx]))
    
    def get_oldest(self) -> Optional[Tuple[int, Tuple[str, str, int]]]:
        """Get the oldest entry. O(1)."""
        with self._lock:
            if self._timestamps:
                return (self._timestamps[0], self._keys[0])
            return None
    
    def __len__(self) -> int:
        return len(self._timestamps)
    
    def clear(self):
        """Clear all data."""
        with self._lock:
            self._timestamps.clear()
            self._keys.clear()


class HostTimeIndex:
    """
    Time index for a specific host: {hostname: SortedList[timestamp]}
    Supports O(log n) range queries per host.
    """
    
    def __init__(self):
        self._indices: Dict[str, List[int]] = defaultdict(list)
        self._lock = threading.RLock()
    
    def insert(self, hostname: str, timestamp: int) -> bool:
        """Insert timestamp for host. Returns True if new, False if duplicate."""
        with self._lock:
            timestamps = self._indices[hostname]
            idx = bisect.bisect_left(timestamps, timestamp)
            if idx < len(timestamps) and timestamps[idx] == timestamp:
                return False  # Duplicate
            timestamps.insert(idx, timestamp)
            return True
    
    def remove(self, hostname: str, timestamp: int) -> bool:
        """Remove timestamp for host."""
        with self._lock:
            timestamps = self._indices.get(hostname)
            if not timestamps:
                return False
            idx = bisect.bisect_left(timestamps, timestamp)
            if idx < len(timestamps) and timestamps[idx] == timestamp:
                timestamps.pop(idx)
                if not timestamps:
                    del self._indices[hostname]
                return True
            return False
    
    def query_range(
        self, hostname: str, start: Optional[int], end: Optional[int]
    ) -> List[int]:
        """Query timestamps within range for a host."""
        with self._lock:
            timestamps = self._indices.get(hostname)
            if not timestamps:
                return []
            
            if start is not None:
                start_idx = bisect.bisect_left(timestamps, start)
            else:
                start_idx = 0
            
            if end is not None:
                end_idx = bisect.bisect_right(timestamps, end)
            else:
                end_idx = len(timestamps)
            
            return timestamps[start_idx:end_idx]
    
    def get_hosts(self) -> List[str]:
        """Get all hostnames."""
        with self._lock:
            return list(self._indices.keys())
    
    def get_host_count(self) -> int:
        """Get number of distinct hosts."""
        return len(self._indices)


class CategoryHostTimeIndex:
    """
    Nested index: {category: {hostname: SortedList[timestamp]}}
    Supports O(log n) range queries by category and host.
    """
    
    def __init__(self):
        self._indices: Dict[str, Dict[str, List[int]]] = defaultdict(lambda: defaultdict(list))
        self._lock = threading.RLock()
    
    def insert(self, category: str, hostname: str, timestamp: int) -> bool:
        """Insert timestamp for category+host. Returns True if new."""
        with self._lock:
            timestamps = self._indices[category][hostname]
            idx = bisect.bisect_left(timestamps, timestamp)
            if idx < len(timestamps) and timestamps[idx] == timestamp:
                return False
            timestamps.insert(idx, timestamp)
            return True
    
    def remove(self, category: str, hostname: str, timestamp: int) -> bool:
        """Remove timestamp for category+host."""
        with self._lock:
            cat_idx = self._indices.get(category)
            if not cat_idx:
                return False
            timestamps = cat_idx.get(hostname)
            if not timestamps:
                return False
            idx = bisect.bisect_left(timestamps, timestamp)
            if idx < len(timestamps) and timestamps[idx] == timestamp:
                timestamps.pop(idx)
                if not timestamps:
                    del cat_idx[hostname]
                if not cat_idx:
                    del self._indices[category]
                return True
            return False
    
    def query_range(
        self, category: str, hostname: Optional[str], start: Optional[int], end: Optional[int]
    ) -> Dict[str, List[int]]:
        """Query timestamps by category, optionally filtered by host."""
        with self._lock:
            cat_idx = self._indices.get(category)
            if not cat_idx:
                return {}
            
            result = {}
            hosts_to_query = [hostname] if hostname else list(cat_idx.keys())
            
            for host in hosts_to_query:
                timestamps = cat_idx.get(host)
                if not timestamps:
                    continue
                
                if start is not None:
                    start_idx = bisect.bisect_left(timestamps, start)
                else:
                    start_idx = 0
                
                if end is not None:
                    end_idx = bisect.bisect_right(timestamps, end)
                else:
                    end_idx = len(timestamps)
                
                result[host] = timestamps[start_idx:end_idx]
            
            return result
    
    def get_categories(self) -> List[str]:
        """Get all categories."""
        with self._lock:
            return list(self._indices.keys())
    
    def get_hosts_for_category(self, category: str) -> List[str]:
        """Get all hosts for a category."""
        with self._lock:
            cat_idx = self._indices.get(category)
            return list(cat_idx.keys()) if cat_idx else []


# =============================================================================
# TIME-SERIES DATABASE ENGINE
# =============================================================================

class TimeSeriesEngine:
    """
    In-Memory Time-Series Database Engine with:
    - Multi-dimensional indexing (O(log n) queries)
    - TTL/Expiration
    - Aggregations
    - Downsampling
    - Backpressure
    - Pagination
    - Dynamic projection
    """
    
    def __init__(self, config: Optional[TSDBConfig] = None):
        self.config = config or TSDBConfig()
        
        # Primary storage: Key -> VersionedPoint
        # Key = (hostname, category, timestamp)
        self._store: Dict[Tuple[str, str, int], VersionedPoint] = {}
        
        # Multi-dimensional indexes
        self._index_host = HostTimeIndex()  # hostname -> sorted timestamps
        self._index_category = CategoryHostTimeIndex()  # category -> host -> sorted timestamps
        self._index_time = TimeIndex()  # Global time index
        
        # Latest point index: (hostname, category) -> key
        self._latest_index: Dict[Tuple[str, str], Tuple[str, str, int]] = {}
        
        # Version history for versioned mode
        self._version_history: Dict[Tuple[str, str, int], List[VersionedPoint]] = {}
        
        # Access tracking for LRU eviction
        self._access_order: List[Tuple[str, str, int]] = []
        self._access_set: Set[Tuple[str, str, int]] = set()
        
        # Statistics
        self._stats = {
            "total_inserts": 0,
            "total_duplicates": 0,
            "total_queries": 0,
            "total_evictions": 0,
            "ttl_purges": 0,
        }
        
        # Thread safety
        self._lock = threading.RLock()
        
        # Last TTL purge time
        self._last_ttl_purge = time.time()
        
        # Monotonic timestamp tracking per (host, category)
        self._last_timestamp: Dict[Tuple[str, str], int] = {}
    
    # =========================================================================
    # VALIDATION
    # =========================================================================
    
    def _validate_point(self, point: MetricPoint) -> None:
        """Validate a metric point before insertion."""
        config = self.config
        
        # Hostname validation
        if not point.hostname:
            raise InvalidMetricError("hostname is required")
        if len(point.hostname) > config.max_hostname_length:
            raise InvalidMetricError(f"hostname exceeds max length ({config.max_hostname_length})")
        
        # Category validation
        if not point.category:
            raise InvalidMetricError("category is required")
        if len(point.category) > config.max_category_length:
            raise InvalidMetricError(f"category exceeds max length ({config.max_category_length})")
        
        # Timestamp validation
        if not isinstance(point.timestamp, int) or point.timestamp < 0:
            raise InvalidTimestampError("timestamp must be a non-negative integer")
        if point.timestamp < config.min_timestamp or point.timestamp > config.max_timestamp:
            raise InvalidTimestampError(
                f"timestamp must be between {config.min_timestamp} and {config.max_timestamp}"
            )
        
        # Metrics validation
        if not point.metrics:
            raise InvalidMetricError("metrics dictionary is required")
        if len(point.metrics) > config.max_metrics_per_point:
            raise InvalidMetricError(
                f"too many metrics ({len(point.metrics)} > {config.max_metrics_per_point})"
            )
        
        for key, value in point.metrics.items():
            if not isinstance(key, str):
                raise InvalidMetricError("metric keys must be strings")
            if len(key) > config.max_metric_key_length:
                raise InvalidMetricError(f"metric key '{key}' exceeds max length")
            if not isinstance(value, (int, float)):
                raise InvalidMetricError(f"metric value for '{key}' must be numeric")
        
        # Monotonic timestamp check
        if config.enforce_monotonic_timestamps:
            hc_key = (point.hostname, point.category)
            last_ts = self._last_timestamp.get(hc_key)
            if last_ts is not None and point.timestamp < last_ts:
                raise InvalidTimestampError(
                    f"timestamp {point.timestamp} is older than last timestamp {last_ts} "
                    f"for ({point.hostname}, {point.category})"
                )
        
        # Cardinality limits
        if self._index_host.get_host_count() >= config.max_hosts:
            if point.hostname not in self._index_host.get_hosts():
                raise MemoryLimitExceeded(f"maximum number of hosts ({config.max_hosts}) reached")
        
        if len(self._index_category.get_categories()) >= config.max_categories:
            if point.category not in self._index_category.get_categories():
                raise MemoryLimitExceeded(
                    f"maximum number of categories ({config.max_categories}) reached"
                )
    
    def _check_backpressure(self) -> bool:
        """Check if backpressure should be applied. Returns True if under threshold."""
        threshold = int(self.config.max_points * self.config.backpressure_threshold)
        return len(self._store) < threshold
    
    def _apply_backpressure(self) -> None:
        """Apply eviction policy when backpressure threshold is exceeded."""
        if self.config.eviction_policy == "fifo":
            self._evict_fifo()
        else:
            self._evict_lru()
    
    def _evict_fifo(self) -> int:
        """Evict oldest points (FIFO). Returns number evicted."""
        evicted = 0
        target = int(self.config.max_points * 0.1)  # Evict 10%
        
        while evicted < target:
            oldest = self._index_time.get_oldest()
            if not oldest:
                break
            _, key = oldest
            if self._delete_point(key):
                evicted += 1
        
        self._stats["total_evictions"] += evicted
        logger.info(f"FIFO eviction: removed {evicted} points")
        return evicted
    
    def _evict_lru(self) -> int:
        """Evict least recently used points. Returns number evicted."""
        evicted = 0
        target = int(self.config.max_points * 0.1)
        
        while self._access_order and evicted < target:
            key = self._access_order.pop(0)
            if key in self._access_set:
                self._access_set.discard(key)
                if self._delete_point(key):
                    evicted += 1
        
        self._stats["total_evictions"] += evicted
        logger.info(f"LRU eviction: removed {evicted} points")
        return evicted
    
    def _record_access(self, key: Tuple[str, str, int]) -> None:
        """Record access for LRU tracking."""
        if self.config.eviction_policy == "lru":
            if key in self._access_set:
                # Move to end (most recent)
                self._access_order.remove(key)
            self._access_order.append(key)
            self._access_set.add(key)
    
    # =========================================================================
    # TTL MANAGEMENT
    # =========================================================================
    
    def _check_ttl_purge(self) -> None:
        """Check if TTL purge is needed and perform it."""
        now = time.time()
        
        # Time-based purge
        if now - self._last_ttl_purge > self.config.ttl_purge_interval:
            self._purge_expired()
            self._last_ttl_purge = now
        
        # Lazy purge during backpressure
        elif len(self._store) > self.config.max_points * self.config.ttl_lazy_purge_ratio:
            self._purge_expired()
    
    def _purge_expired(self) -> int:
        """Purge expired points based on TTL. Returns count of purged points."""
        now = int(time.time())
        expiry_threshold = now - self.config.ttl_seconds
        
        # Find all expired keys
        expired_keys = self._index_time.query_range(None, expiry_threshold)
        
        purged = 0
        for key in expired_keys:
            if self._delete_point(key):
                purged += 1
        
        self._stats["ttl_purges"] += purged
        if purged > 0:
            logger.info(f"TTL purge: removed {purged} expired points")
        
        return purged
    
    def _is_expired(self, timestamp: int) -> bool:
        """Check if a timestamp is expired based on TTL."""
        now = int(time.time())
        return timestamp < now - self.config.ttl_seconds
    
    # =========================================================================
    # INGESTION
    # =========================================================================
    
    def insert(self, point: MetricPoint, overwrite: Optional[bool] = None) -> Tuple[bool, str]:
        """
        Insert a metric point with idempotence guarantee.
        
        Returns:
            (success, message): True if inserted/updated, False if rejected
        """
        with self._lock:
            # Validation
            self._validate_point(point)
            
            # TTL purge check
            self._check_ttl_purge()
            
            # Note: We don't reject expired timestamps on insert
            # TTL only affects automatic purge, not ingestion capability
            
            key = (point.hostname, point.category, point.timestamp)
            
            # Backpressure check
            if not self._check_backpressure():
                self._apply_backpressure()
            
            # Check for existing point (O(1))
            existing = self._store.get(key)
            
            if existing:
                self._stats["total_duplicates"] += 1
                
                mode = self.config.versioning_mode
                if overwrite is not None:
                    mode = "overwrite" if overwrite else "reject"
                
                if mode == "reject":
                    return False, "duplicate key exists, overwrite rejected"
                
                elif mode == "overwrite":
                    # Update existing point
                    existing.point = point
                    existing.version += 1
                    existing.updated_at = time.time()
                    self._record_access(key)
                    self._update_latest(point)
                    return True, "updated existing point"
                
                elif mode == "versioned":
                    # Store new version
                    history = self._version_history.setdefault(key, [existing])
                    new_version = VersionedPoint(
                        point=point,
                        version=len(history) + 1
                    )
                    self._store[key] = new_version
                    history.append(new_version)
                    
                    # Limit versions
                    if len(history) > self.config.max_versions_per_key:
                        old_version = history.pop(0)
                        self._stats["total_evictions"] += 1
                    
                    self._record_access(key)
                    self._update_latest(point)
                    return True, f"stored as version {new_version.version}"
            else:
                # New point insertion
                versioned = VersionedPoint(point=point)
                self._store[key] = versioned
                
                # Update indexes (all O(log n))
                self._index_host.insert(point.hostname, point.timestamp)
                self._index_category.insert(point.category, point.hostname, point.timestamp)
                self._index_time.insert(point.timestamp, key)
                
                # Update latest index
                self._update_latest(point)
                
                # Track for LRU
                self._record_access(key)
                
                # Update monotonic tracking
                if self.config.enforce_monotonic_timestamps:
                    self._last_timestamp[(point.hostname, point.category)] = point.timestamp
                
                self._stats["total_inserts"] += 1
                return True, "inserted new point"
    
    def insert_batch(
        self, points: List[MetricPoint], stop_on_error: bool = False
    ) -> Tuple[int, int, List[str]]:
        """
        Insert multiple points.
        
        Returns:
            (success_count, failure_count, errors)
        """
        success = 0
        failures = 0
        errors = []
        
        for i, point in enumerate(points):
            try:
                ok, msg = self.insert(point)
                if ok:
                    success += 1
                else:
                    failures += 1
                    errors.append(f"Point {i}: {msg}")
                    if stop_on_error:
                        break
            except TSDBError as e:
                failures += 1
                errors.append(f"Point {i}: {str(e)}")
                if stop_on_error:
                    break
        
        return success, failures, errors
    
    def _update_latest(self, point: MetricPoint) -> None:
        """Update the latest index for O(1) latest queries."""
        hc_key = (point.hostname, point.category)
        existing = self._latest_index.get(hc_key)
        
        if existing is None or point.timestamp >= existing[2]:
            self._latest_index[hc_key] = (point.hostname, point.category, point.timestamp)
    
    def _delete_point(self, key: Tuple[str, str, int]) -> bool:
        """Delete a point and update all indexes."""
        versioned = self._store.get(key)
        if not versioned:
            return False
        
        hostname, category, timestamp = key
        
        # Remove from store
        del self._store[key]
        
        # Remove from indexes
        self._index_host.remove(hostname, timestamp)
        self._index_category.remove(category, hostname, timestamp)
        self._index_time.remove(timestamp, key)
        
        # Remove from latest index if needed
        hc_key = (hostname, category)
        if self._latest_index.get(hc_key) == key:
            del self._latest_index[hc_key]
        
        # Remove from version history
        self._version_history.pop(key, None)
        
        # Remove from access tracking
        self._access_set.discard(key)
        
        return True
    
    # =========================================================================
    # QUERY OPERATIONS
    # =========================================================================
    
    def get_latest(self) -> Dict[str, Any]:
        """
        Get latest metrics per (host, category) pair.
        O(1) complexity for index lookup, O(k) for result assembly.
        """
        with self._lock:
            self._stats["total_queries"] += 1
            
            if not self._latest_index:
                return {"timestamp": 0, "points": []}
            
            points = []
            max_timestamp = 0
            
            for key in self._latest_index.values():
                versioned = self._store.get(key)
                if versioned:
                    points.append(versioned.point.to_dict())
                    max_timestamp = max(max_timestamp, versioned.point.timestamp)
                    self._record_access(key)
            
            return {"timestamp": max_timestamp, "points": points}
    
    def query_by_category(
        self,
        category: str,
        start: Optional[int] = None,
        end: Optional[int] = None,
        hostname: Optional[str] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        fields: Optional[List[str]] = None,
        agg: Optional[str] = None,
        step: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Query metrics by category with optional filtering and aggregation.
        O(log n + k) complexity.
        """
        with self._lock:
            self._stats["total_queries"] += 1
            
            # Get timestamps per host using category index
            host_timestamps = self._index_category.query_range(category, hostname, start, end)
            
            if not host_timestamps:
                return {"category": category, "hosts": []}
            
            hosts_data = []
            
            for host, timestamps in host_timestamps.items():
                # Apply pagination
                if offset > 0:
                    timestamps = timestamps[offset:]
                if limit is not None:
                    timestamps = timestamps[:limit]
                
                if not timestamps:
                    continue
                
                series = []
                
                for ts in timestamps:
                    key = (host, category, ts)
                    versioned = self._store.get(key)
                    
                    if versioned:
                        self._record_access(key)
                        metrics = versioned.point.metrics
                        
                        # Dynamic projection
                        if fields:
                            metrics = {f: metrics.get(f) for f in fields if f in metrics}
                        
                        series.append({
                            "timestamp": ts,
                            "metrics": metrics
                        })
                
                # Apply downsampling
                if step and step > 0:
                    series = self._downsample(series, step, fields)
                
                # Apply aggregation
                if agg and series:
                    series = self._aggregate(series, agg, fields)
                
                hosts_data.append({
                    "hostname": host,
                    "series": series
                })
            
            return {"category": category, "hosts": hosts_data}
    
    def query_by_host(
        self,
        hostname: str,
        start: Optional[int] = None,
        end: Optional[int] = None,
        category: Optional[str] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        fields: Optional[List[str]] = None,
        agg: Optional[str] = None,
        step: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Query metrics by hostname.
        O(log n + k) complexity.
        """
        with self._lock:
            self._stats["total_queries"] += 1
            
            timestamps = self._index_host.query_range(hostname, start, end)
            
            if not timestamps:
                return {"hostname": hostname, "series": []}
            
            # Apply pagination
            if offset > 0:
                timestamps = timestamps[offset:]
            if limit is not None:
                timestamps = timestamps[:limit]
            
            series = []
            
            for ts in timestamps:
                # Need to find all categories for this host+timestamp
                for key, versioned in self._store.items():
                    if key[0] == hostname and key[2] == ts:
                        if category and key[1] != category:
                            continue
                        
                        self._record_access(key)
                        metrics = versioned.point.metrics
                        
                        if fields:
                            metrics = {f: metrics.get(f) for f in fields if f in metrics}
                        
                        series.append({
                            "timestamp": ts,
                            "category": key[1],
                            "metrics": metrics
                        })
            
            series.sort(key=lambda x: x["timestamp"])
            
            if step and step > 0:
                series = self._downsample(series, step, fields)
            
            if agg and series:
                series = self._aggregate(series, agg, fields)
            
            return {"hostname": hostname, "series": series}
    
    def query_range(
        self,
        start: Optional[int] = None,
        end: Optional[int] = None,
        hostname: Optional[str] = None,
        category: Optional[str] = None,
        limit: Optional[int] = None,
        offset: int = 0,
        fields: Optional[List[str]] = None,
        agg: Optional[str] = None,
        step: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Query metrics by time range with optional filtering.
        O(log n + k) complexity using global time index.
        """
        with self._lock:
            self._stats["total_queries"] += 1
            
            keys = self._index_time.query_range(start, end)
            
            # Apply filters
            if hostname:
                keys = [k for k in keys if k[0] == hostname]
            if category:
                keys = [k for k in keys if k[1] == category]
            
            # Apply pagination
            if offset > 0:
                keys = keys[offset:]
            if limit is not None:
                keys = keys[:limit]
            
            results = []
            
            for key in keys:
                versioned = self._store.get(key)
                if versioned:
                    self._record_access(key)
                    metrics = versioned.point.metrics
                    
                    if fields:
                        metrics = {f: metrics.get(f) for f in fields if f in metrics}
                    
                    results.append({
                        "hostname": key[0],
                        "category": key[1],
                        "timestamp": key[2],
                        "metrics": metrics
                    })
            
            if step and step > 0:
                results = self._downsample(results, step, fields)
            
            if agg and results:
                results = self._aggregate(results, agg, fields)
            
            return results
    
    # =========================================================================
    # AGGREGATION
    # =========================================================================
    
    def _aggregate(
        self,
        series: List[Dict[str, Any]],
        agg: str,
        fields: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Apply aggregation to series.
        Supported: mean, max, min, sum
        """
        if not series:
            return series
        
        all_metrics = set()
        for point in series:
            if "metrics" in point:
                all_metrics.update(point["metrics"].keys())
        
        if fields:
            all_metrics = all_metrics.intersection(fields)
        
        agg_funcs = {
            "mean": lambda x: sum(x) / len(x) if x else 0,
            "max": max,
            "min": min,
            "sum": sum,
        }
        
        if agg not in agg_funcs:
            return series
        
        agg_func = agg_funcs[agg]
        aggregated_metrics = {}
        
        for metric in all_metrics:
            values = []
            for point in series:
                val = point.get("metrics", {}).get(metric)
                if val is not None:
                    values.append(val)
            
            if values:
                aggregated_metrics[metric] = agg_func(values)
        
        # Return single aggregated point
        min_ts = min(p["timestamp"] for p in series)
        max_ts = max(p["timestamp"] for p in series)
        
        return [{
            "timestamp": min_ts,
            "timestamp_end": max_ts,
            "count": len(series),
            "aggregation": agg,
            "metrics": aggregated_metrics
        }]
    
    # =========================================================================
    # DOWNSAMPLING
    # =========================================================================
    
    def _downsample(
        self,
        series: List[Dict[str, Any]],
        step: int,
        fields: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Downsample series by time window (step seconds).
        Returns aggregated points per window.
        """
        if not series or step <= 0:
            return series
        
        # Group by time window
        windows: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
        
        for point in series:
            ts = point["timestamp"]
            window_start = (ts // step) * step
            windows[window_start].append(point)
        
        # Aggregate each window
        result = []
        for window_start in sorted(windows.keys()):
            window_points = windows[window_start]
            
            all_metrics = set()
            for p in window_points:
                all_metrics.update(p.get("metrics", {}).keys())
            
            if fields:
                all_metrics = all_metrics.intersection(fields)
            
            aggregated = {}
            for metric in all_metrics:
                values = []
                for p in window_points:
                    val = p.get("metrics", {}).get(metric)
                    if val is not None:
                        values.append(val)
                if values:
                    aggregated[metric] = sum(values) / len(values)
            
            result.append({
                "timestamp": window_start,
                "timestamp_end": window_start + step - 1,
                "count": len(window_points),
                "metrics": aggregated
            })
        
        return result
    
    # =========================================================================
    # META OPERATIONS
    # =========================================================================
    
    def get_hosts(self) -> List[str]:
        """Get all distinct hostnames. O(n) for index scan."""
        with self._lock:
            return sorted(self._index_host.get_hosts())
    
    def get_categories(self) -> List[str]:
        """Get all distinct categories. O(n) for index scan."""
        with self._lock:
            return sorted(self._index_category.get_categories())
    
    def get_stats(self) -> Dict[str, Any]:
        """Get engine statistics."""
        with self._lock:
            return {
                "store_size": len(self._store),
                "max_points": self.config.max_points,
                "utilization": len(self._store) / self.config.max_points,
                "distinct_hosts": self._index_host.get_host_count(),
                "distinct_categories": len(self._index_category.get_categories()),
                "latest_index_size": len(self._latest_index),
                **self._stats
            }
    
    def clear(self) -> int:
        """Clear all data. Returns count of cleared points."""
        with self._lock:
            count = len(self._store)
            self._store.clear()
            self._index_host._indices.clear()
            self._index_category._indices.clear()
            self._index_time.clear()
            self._latest_index.clear()
            self._version_history.clear()
            self._access_order.clear()
            self._access_set.clear()
            self._last_timestamp.clear()
            return count
    
    def delete_by_host(self, hostname: str) -> int:
        """Delete all points for a hostname. Returns count deleted."""
        with self._lock:
            keys_to_delete = [k for k in self._store.keys() if k[0] == hostname]
            count = 0
            for key in keys_to_delete:
                if self._delete_point(key):
                    count += 1
            return count
    
    def delete_by_category(self, category: str) -> int:
        """Delete all points for a category. Returns count deleted."""
        with self._lock:
            keys_to_delete = [k for k in self._store.keys() if k[1] == category]
            count = 0
            for key in keys_to_delete:
                if self._delete_point(key):
                    count += 1
            return count