"""
Time-Series Database API - FastAPI Implementation
==================================================

High-performance in-memory time-series database with:
- Multi-dimensional indexing
- O(log n) queries
- Aggregations & Downsampling
- TTL & Backpressure
- Pagination & Dynamic Projection

API Endpoints:
- POST /api/v1/ingest/metrics - Single point ingestion
- POST /api/v1/ingest/batch - Batch ingestion
- GET /api/v1/query/category/{category} - Query by category
- GET /api/v1/query/host/{hostname} - Query by host
- GET /api/v1/query/range - Query by time range
- GET /api/v1/query/latest - Latest metrics snapshot
- GET /api/v1/meta/hosts - List all hosts
- GET /api/v1/meta/categories - List all categories
- GET /api/v1/stats - Engine statistics
- DELETE /api/v1/data/host/{hostname} - Delete host data
- DELETE /api/v1/data/category/{category} - Delete category data
"""

from fastapi import FastAPI, Query, HTTPException, Path, Body
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, validator
from typing import List, Dict, Optional, Any, Union
from enum import Enum
import time
import logging

from tsdb_engine import (
    TimeSeriesEngine,
    TSDBConfig,
    MetricPoint,
    TSDBError,
    DuplicateKeyError,
    MemoryLimitExceeded,
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# =============================================================================
# CONFIGURATION
# =============================================================================

# Create engine with production-ready config
config = TSDBConfig(
    max_points=1_000_000,
    max_hosts=10_000,
    max_categories=1_000,
    ttl_seconds=86400,
    backpressure_threshold=0.9,
    eviction_policy="fifo",
    versioning_mode="overwrite",
)

engine = TimeSeriesEngine(config)

# =============================================================================
# PYDANTIC MODELS
# =============================================================================

class AggregationType(str, Enum):
    MEAN = "mean"
    MAX = "max"
    MIN = "min"
    SUM = "sum"


class IngestMode(str, Enum):
    OVERWRITE = "overwrite"
    REJECT = "reject"


class MetricPointModel(BaseModel):
    hostname: str = Field(..., description="Host identifier")
    category: str = Field(..., description="Metric category")
    timestamp: int = Field(..., description="Unix timestamp (seconds)")
    metrics: Dict[str, float] = Field(..., description="Metric values")
    tags: Optional[Dict[str, str]] = Field(None, description="Optional tags")

    @validator('hostname')
    def validate_hostname(cls, v):
        if not v or not v.strip():
            raise ValueError('hostname cannot be empty')
        return v.strip()

    @validator('category')
    def validate_category(cls, v):
        if not v or not v.strip():
            raise ValueError('category cannot be empty')
        return v.strip()

    @validator('timestamp')
    def validate_timestamp(cls, v):
        if v < 946684800:  # Year 2000
            raise ValueError('timestamp must be >= year 2000')
        if v > 4102444800:  # Year 2100
            raise ValueError('timestamp must be <= year 2100')
        return v

    @validator('metrics')
    def validate_metrics(cls, v):
        if not v:
            raise ValueError('metrics cannot be empty')
        return v


class MetricBatchModel(BaseModel):
    points: List[MetricPointModel] = Field(..., description="List of metric points")


class IngestResponse(BaseModel):
    status: str = "stored"
    inserted: int = 1
    message: str = "Point inserted successfully"


class BatchIngestResponse(BaseModel):
    status: str
    inserted: int
    failed: int
    errors: List[str] = []


class HostSeriesPoint(BaseModel):
    timestamp: int
    category: Optional[str] = None
    metrics: Dict[str, float]


class HostSeries(BaseModel):
    hostname: str
    series: List[HostSeriesPoint]


class HostCategorySeriesPoint(BaseModel):
    timestamp: int
    metrics: Dict[str, float]


class HostCategorySeries(BaseModel):
    hostname: str
    series: List[HostCategorySeriesPoint]


class CategoryMetrics(BaseModel):
    category: str
    hosts: List[HostCategorySeries]


class LatestSnapshot(BaseModel):
    timestamp: int
    points: List[Dict[str, Any]]


class HostsList(BaseModel):
    hosts: List[str]


class CategoriesList(BaseModel):
    categories: List[str]


class EngineStats(BaseModel):
    store_size: int
    max_points: int
    utilization: float
    distinct_hosts: int
    distinct_categories: int
    latest_index_size: int
    total_inserts: int
    total_duplicates: int
    total_queries: int
    total_evictions: int
    ttl_purges: int


class DeleteResponse(BaseModel):
    deleted: int
    message: str


class RangeQueryResult(BaseModel):
    points: List[Dict[str, Any]]
    count: int


class HealthResponse(BaseModel):
    status: str
    store_size: int
    uptime_seconds: float


# =============================================================================
# FASTAPI APPLICATION
# =============================================================================

app = FastAPI(
    title="Time-Series Database API",
    description="""
    High-performance in-memory time-series database with multi-dimensional indexing.
    
    ## Features
    - **O(log n) queries** using bisect-based indexes
    - **Multi-dimensional indexing** by host, category, and time
    - **Aggregations**: mean, max, min, sum
    - **Downsampling** by configurable time windows
    - **TTL/Expiration** with automatic purge
    - **Backpressure** with FIFO/LRU eviction
    - **Pagination** with limit/offset
    - **Dynamic projection** of metric fields
    
    ## Complexity Guarantees
    | Operation | Complexity |
    |-----------|------------|
    | Insert | O(log n) |
    | Duplicate check | O(1) |
    | Query | O(log n + k) |
    | Aggregation | O(k) |
    | Latest | O(1) |
    """,
    version="2.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

# Track startup time
_start_time = time.time()


# =============================================================================
# EXCEPTION HANDLERS
# =============================================================================

@app.exception_handler(TSDBError)
async def tsdb_exception_handler(request, exc):
    return JSONResponse(
        status_code=400,
        content={"detail": str(exc)}
    )


@app.exception_handler(MemoryLimitExceeded)
async def memory_exception_handler(request, exc):
    return JSONResponse(
        status_code=507,
        content={"detail": str(exc)}
    )


# =============================================================================
# INGESTION ENDPOINTS
# =============================================================================

@app.post(
    "/api/v1/ingest/metrics",
    response_model=IngestResponse,
    status_code=200,
    summary="Insert a single metric point (idempotent)",
    description="""
    Insert a single metric point with idempotent behavior.
    
    The key is defined as (hostname, category, timestamp).
    - If the key doesn't exist, the point is inserted.
    - If the key exists and overwrite=true (default), the point is updated.
    - If the key exists and overwrite=false, the request is rejected.
    """
)
async def insert_metric(
    point: MetricPointModel,
    overwrite: Optional[bool] = Query(True, description="Overwrite existing points")
):
    try:
        internal_point = MetricPoint(
            hostname=point.hostname,
            category=point.category,
            timestamp=point.timestamp,
            metrics=point.metrics,
            tags=point.tags,
        )
        
        success, message = engine.insert(internal_point, overwrite=overwrite)
        
        if success:
            return IngestResponse(
                status="stored" if "new" in message else "updated",
                inserted=1,
                message=message
            )
        else:
            raise HTTPException(status_code=409, detail=message)
            
    except TSDBError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post(
    "/api/v1/ingest/batch",
    response_model=BatchIngestResponse,
    status_code=200,
    summary="Insert multiple metric points (idempotent)",
    description="""
    Insert multiple metric points in a single request.
    
    Each point is processed independently with idempotent behavior.
    Returns counts of successful and failed insertions.
    """
)
async def insert_batch(
    batch: MetricBatchModel,
    stop_on_error: bool = Query(False, description="Stop processing on first error"),
    overwrite: Optional[bool] = Query(True, description="Overwrite existing points")
):
    if not batch.points:
        raise HTTPException(status_code=400, detail="Batch cannot be empty")
    
    if len(batch.points) > 10000:
        raise HTTPException(status_code=400, detail="Batch size cannot exceed 10000 points")
    
    internal_points = [
        MetricPoint(
            hostname=p.hostname,
            category=p.category,
            timestamp=p.timestamp,
            metrics=p.metrics,
            tags=p.tags,
        )
        for p in batch.points
    ]
    
    success, failures, errors = engine.insert_batch(internal_points, stop_on_error)
    
    status = "partial" if failures > 0 else "stored"
    
    return BatchIngestResponse(
        status=status,
        inserted=success,
        failed=failures,
        errors=errors[:10]  # Limit error messages
    )


# =============================================================================
# QUERY ENDPOINTS
# =============================================================================

@app.get(
    "/api/v1/query/latest",
    response_model=LatestSnapshot,
    summary="Get latest metrics per (host, category)",
    description="""
    Returns the most recent metric point for each (hostname, category) pair.
    
    This operation is O(1) for index lookup thanks to the dedicated latest index.
    """
)
async def get_latest_metrics():
    result = engine.get_latest()
    return LatestSnapshot(**result)


@app.get(
    "/api/v1/query/category/{category}",
    response_model=CategoryMetrics,
    summary="Query metrics by category",
    description="""
    Query all metrics for a specific category, grouped by host.
    
    Supports:
    - Time range filtering (start, end)
    - Host filtering (hostname)
    - Pagination (limit, offset)
    - Field projection (fields)
    - Aggregation (agg: mean, max, min, sum)
    - Downsampling (step: time window in seconds)
    """
)
async def query_by_category(
    category: str = Path(..., description="Category name"),
    start: Optional[int] = Query(None, description="Start timestamp (inclusive)"),
    end: Optional[int] = Query(None, description="End timestamp (inclusive)"),
    hostname: Optional[str] = Query(None, description="Filter by hostname"),
    limit: Optional[int] = Query(None, description="Max points per host", ge=1, le=10000),
    offset: int = Query(0, description="Offset for pagination", ge=0),
    fields: Optional[str] = Query(None, description="Comma-separated fields to project"),
    agg: Optional[AggregationType] = Query(None, description="Aggregation type"),
    step: Optional[int] = Query(None, description="Downsampling window (seconds)", ge=1),
):
    field_list = fields.split(",") if fields else None
    
    result = engine.query_by_category(
        category=category,
        start=start,
        end=end,
        hostname=hostname,
        limit=limit,
        offset=offset,
        fields=field_list,
        agg=agg.value if agg else None,
        step=step,
    )
    
    return CategoryMetrics(**result)


@app.get(
    "/api/v1/query/host/{hostname}",
    response_model=HostSeries,
    summary="Query metrics by hostname",
    description="""
    Query all metrics for a specific host.
    
    Supports:
    - Time range filtering (start, end)
    - Category filtering (category)
    - Pagination (limit, offset)
    - Field projection (fields)
    - Aggregation (agg: mean, max, min, sum)
    - Downsampling (step: time window in seconds)
    """
)
async def query_by_host(
    hostname: str = Path(..., description="Hostname"),
    start: Optional[int] = Query(None, description="Start timestamp (inclusive)"),
    end: Optional[int] = Query(None, description="End timestamp (inclusive)"),
    category: Optional[str] = Query(None, description="Filter by category"),
    limit: Optional[int] = Query(None, description="Max points", ge=1, le=10000),
    offset: int = Query(0, description="Offset for pagination", ge=0),
    fields: Optional[str] = Query(None, description="Comma-separated fields to project"),
    agg: Optional[AggregationType] = Query(None, description="Aggregation type"),
    step: Optional[int] = Query(None, description="Downsampling window (seconds)", ge=1),
):
    field_list = fields.split(",") if fields else None
    
    result = engine.query_by_host(
        hostname=hostname,
        start=start,
        end=end,
        category=category,
        limit=limit,
        offset=offset,
        fields=field_list,
        agg=agg.value if agg else None,
        step=step,
    )
    
    return HostSeries(**result)


@app.get(
    "/api/v1/query/range",
    response_model=RangeQueryResult,
    summary="Query metrics by time range",
    description="""
    Query all metrics within a time range.
    
    Supports:
    - Time range filtering (start, end) - required
    - Host filtering (hostname)
    - Category filtering (category)
    - Pagination (limit, offset)
    - Field projection (fields)
    - Aggregation (agg: mean, max, min, sum)
    - Downsampling (step: time window in seconds)
    """
)
async def query_range(
    start: Optional[int] = Query(None, description="Start timestamp (inclusive)"),
    end: Optional[int] = Query(None, description="End timestamp (inclusive)"),
    hostname: Optional[str] = Query(None, description="Filter by hostname"),
    category: Optional[str] = Query(None, description="Filter by category"),
    limit: Optional[int] = Query(None, description="Max points", ge=1, le=10000),
    offset: int = Query(0, description="Offset for pagination", ge=0),
    fields: Optional[str] = Query(None, description="Comma-separated fields to project"),
    agg: Optional[AggregationType] = Query(None, description="Aggregation type"),
    step: Optional[int] = Query(None, description="Downsampling window (seconds)", ge=1),
):
    field_list = fields.split(",") if fields else None
    
    result = engine.query_range(
        start=start,
        end=end,
        hostname=hostname,
        category=category,
        limit=limit,
        offset=offset,
        fields=field_list,
        agg=agg.value if agg else None,
        step=step,
    )
    
    return RangeQueryResult(points=result, count=len(result))


# =============================================================================
# META ENDPOINTS
# =============================================================================

@app.get(
    "/api/v1/meta/hosts",
    response_model=HostsList,
    summary="List all distinct hosts",
    description="Returns a sorted list of all unique hostnames in the database."
)
async def list_hosts():
    hosts = engine.get_hosts()
    return HostsList(hosts=hosts)


@app.get(
    "/api/v1/meta/categories",
    response_model=CategoriesList,
    summary="List all distinct categories",
    description="Returns a sorted list of all unique categories in the database."
)
async def list_categories():
    categories = engine.get_categories()
    return CategoriesList(categories=categories)


@app.get(
    "/api/v1/stats",
    response_model=EngineStats,
    summary="Get engine statistics",
    description="Returns detailed statistics about the time-series engine."
)
async def get_stats():
    stats = engine.get_stats()
    return EngineStats(**stats)


@app.get(
    "/api/v1/health",
    response_model=HealthResponse,
    summary="Health check",
    description="Returns the health status of the service."
)
async def health_check():
    return HealthResponse(
        status="healthy",
        store_size=engine.get_stats()["store_size"],
        uptime_seconds=time.time() - _start_time
    )


# =============================================================================
# DELETE ENDPOINTS
# =============================================================================

@app.delete(
    "/api/v1/data/host/{hostname}",
    response_model=DeleteResponse,
    summary="Delete all data for a host",
    description="Deletes all metric points associated with the specified hostname."
)
async def delete_host_data(
    hostname: str = Path(..., description="Hostname to delete")
):
    deleted = engine.delete_by_host(hostname)
    return DeleteResponse(
        deleted=deleted,
        message=f"Deleted {deleted} points for host '{hostname}'"
    )


@app.delete(
    "/api/v1/data/category/{category}",
    response_model=DeleteResponse,
    summary="Delete all data for a category",
    description="Deletes all metric points associated with the specified category."
)
async def delete_category_data(
    category: str = Path(..., description="Category to delete")
):
    deleted = engine.delete_by_category(category)
    return DeleteResponse(
        deleted=deleted,
        message=f"Deleted {deleted} points for category '{category}'"
    )


@app.delete(
    "/api/v1/data/all",
    response_model=DeleteResponse,
    summary="Clear all data",
    description="Clears all metric points from the database."
)
async def clear_all_data():
    deleted = engine.clear()
    return DeleteResponse(
        deleted=deleted,
        message=f"Cleared {deleted} points from database"
    )


# =============================================================================
# APPLICATION LIFECYCLE
# =============================================================================

@app.on_event("startup")
async def startup_event():
    logger.info("Time-Series Database API starting up...")
    logger.info(f"Configuration: max_points={config.max_points}, ttl={config.ttl_seconds}s")


@app.on_event("shutdown")
async def shutdown_event():
    logger.info("Time-Series Database API shutting down...")
    stats = engine.get_stats()
    logger.info(f"Final stats: {stats}")


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)