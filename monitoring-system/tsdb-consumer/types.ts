/**
 * Type Definitions for TSDB Consumer
 * ===================================
 * Strict type definitions for the RabbitMQ → TSDB consumer.
 */

// =============================================================================
// MESSAGE TYPES
// =============================================================================

/**
 * Message consumed from RabbitMQ
 * Must match producer's enriched message format
 */
export interface ConsumerMessage {
    id: string;
    hostname: string;
    category: string;
    timestamp: number;
    metrics: Record<string, number>;
    tags?: Record<string, string>;
    ingest_timestamp: number;
    version?: string;
    source_ip?: string;
  }
  
  /**
   * TSDB API request payload (for single and batch)
   */
  export interface TSDBMetricPayload {
    hostname: string;
    category: string;
    timestamp: number;
    metrics: Record<string, number>;
    tags?: Record<string, string>;
  }
  
  /**
   * Batch request for TSDB
   */
  export interface TSDBBatchPayload {
    points: TSDBMetricPayload[];
  }
  
  /**
   * TSDB API response
   */
  export interface TSDBResponse {
    status: string;
    inserted?: number;
    failed?: number;
    errors?: string[];
    message?: string;
  }
  
  // =============================================================================
  // RABBITMQ TYPES
  // =============================================================================
  
  export interface RabbitMQConfig {
    url: string;
    queue: string;
    exchange: string;
    routingKey: string;
    prefetch: number;
    dlq: DLQConfig;
    reconnection: ReconnectionConfig;
  }
  
  export interface DLQConfig {
    enabled: boolean;
    exchange: string;
    routingKey: string;
    queue: string;
    maxRetries: number;
  }
  
  export interface ReconnectionConfig {
    initialDelayMs: number;
    maxDelayMs: number;
    maxAttempts: number;
  }
  
  export interface MessageContext {
    message: ConsumerMessage;
    deliveryTag: bigint;
    retryCount: number;
    receivedAt: number;
    correlationId: string;
  }
  
  // =============================================================================
  // BATCH TYPES
  // =============================================================================
  
  export interface BatchConfig {
    maxSize: number;
    flushIntervalMs: number;
    timeoutMs: number;
  }
  
  export interface BatchItem {
    message: ConsumerMessage;
    deliveryTag: bigint;
    retryCount: number;
    receivedAt: number;
  }
  
  export interface BatchResult {
    success: boolean;
    ackCount: number;
    nackCount: number;
    dlqCount: number;
    errors: BatchError[];
    latencyMs: number;
  }
  
  export interface BatchError {
    messageId: string;
    error: string;
    code?: number;
  }
  
  // =============================================================================
  // CIRCUIT BREAKER TYPES
  // =============================================================================
  
  export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';
  
  export interface CircuitBreakerConfig {
    failureThreshold: number;
    successThreshold: number;
    openTimeoutMs: number;
    halfOpenMaxCalls: number;
  }
  
  export interface CircuitBreakerState {
    state: CircuitState;
    failureCount: number;
    successCount: number;
    lastFailureTime: number;
    lastStateChange: number;
    totalCalls: number;
    totalFailures: number;
  }
  
  // =============================================================================
  // RETRY TYPES
  // =============================================================================
  
  export interface RetryConfig {
    maxAttempts: number;
    baseDelayMs: number;
    maxDelayMs: number;
    jitterFactor: number;
  }
  
  export interface RetryState {
    attempt: number;
    nextDelayMs: number;
    totalDelayMs: number;
    lastError?: Error;
  }
  
  // =============================================================================
  // BACKPRESSURE TYPES
  // =============================================================================
  
  export interface BackpressureConfig {
    highLatencyThresholdMs: number;
    highErrorRateThreshold: number;
    slowDownFactor: number;
    pauseThreshold: number;
    resumeThreshold: number;
  }
  
  export interface BackpressureState {
    level: 'normal' | 'slowdown' | 'paused';
    currentLatencyMs: number;
    currentErrorRate: number;
    currentWorkers: number;
    maxWorkers: number;
    consecutiveErrors: number;
  }
  
  // =============================================================================
  // WORKER POOL TYPES
  // =============================================================================
  
  export interface WorkerPoolConfig {
    minWorkers: number;
    maxWorkers: number;
    queueSize: number;
    idleTimeoutMs: number;
  }
  
  export interface WorkerStats {
    id: number;
    active: boolean;
    messagesProcessed: number;
    errors: number;
    lastActivity: number;
  }
  
  // =============================================================================
  // METRICS TYPES
  // =============================================================================
  
  export interface ConsumerMetrics {
    // Counters
    messagesConsumed: number;
    messagesAcked: number;
    messagesNacked: number;
    messagesRetried: number;
    messagesToDLQ: number;
    batchesProcessed: number;
    batchesFailed: number;
    
    // Gauges
    currentBatchSize: number;
    currentQueueDepth: number;
    currentWorkers: number;
    circuitBreakerState: number; // 0=closed, 1=open, 2=half_open
    
    // Histograms
    consumeLatencyMs: number;
    batchLatencyMs: number;
    tsdbLatencyMs: number;
    processingTimeMs: number;
    
    // Rates
    consumeRate: number;
    ackRate: number;
    nackRate: number;
    errorRate: number;
    
    // Timestamps
    startTime: number;
    lastMessageTime: number;
    lastBatchTime: number;
  }
  
  export interface MetricSnapshot extends ConsumerMetrics {
    uptimeSeconds: number;
  }
  
  // =============================================================================
  // HTTP CLIENT TYPES
  // =============================================================================
  
  export interface TSDBClientConfig {
    baseUrl: string;
    timeoutMs: number;
    maxConnections: number;
    keepAlive: boolean;
    retryAttempts: number;
  }
  
  export interface HttpRequestOptions {
    method: 'GET' | 'POST' | 'PUT' | 'DELETE';
    path: string;
    body?: unknown;
    headers?: Record<string, string>;
    timeout?: number;
  }
  
  export interface HttpResponse {
    statusCode: number;
    headers: Record<string, string>;
    body: unknown;
    latencyMs: number;
  }
  
  // =============================================================================
  // LOG TYPES
  // =============================================================================
  
  export type LogLevel = 'debug' | 'info' | 'warn' | 'error';
  
  export interface StructuredLog {
    timestamp: string;
    level: LogLevel;
    service: string;
    version: string;
    message: string;
    correlation_id?: string;
    message_id?: string;
    hostname?: string;
    category?: string;
    retry_count?: number;
    batch_size?: number;
    latency_ms?: number;
    error?: {
      name: string;
      message: string;
      stack?: string;
    };
    [key: string]: unknown;
  }
  
  // =============================================================================
  // ERROR TYPES
  // =============================================================================
  
  export class ConsumerError extends Error {
    constructor(
      message: string,
      public readonly code: string,
      public readonly retryable: boolean = true
    ) {
      super(message);
      this.name = 'ConsumerError';
    }
  }
  
  export class TSDBError extends Error {
    constructor(
      message: string,
      public readonly statusCode: number,
      public readonly retryable: boolean
    ) {
      super(message);
      this.name = 'TSDBError';
    }
  }
  
  export class CircuitBreakerOpenError extends Error {
    constructor() {
      super('Circuit breaker is OPEN');
      this.name = 'CircuitBreakerOpenError';
    }
  }
  
  export class BatchFullError extends Error {
    constructor() {
      super('Batch is full');
      this.name = 'BatchFullError';
    }
  }
  
  // =============================================================================
  // CONFIGURATION TYPES
  // =============================================================================
  
  export interface AppConfig {
    rabbitmq: RabbitMQConfig;
    tsdb: TSDBClientConfig;
    batch: BatchConfig;
    circuitBreaker: CircuitBreakerConfig;
    backpressure: BackpressureConfig;
    workers: WorkerPoolConfig;
    version: string;
    logLevel: LogLevel;
  }
  