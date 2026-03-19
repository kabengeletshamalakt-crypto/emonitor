/**
 * Type Definitions for HTTP Listener
 * ===================================
 * Strict type definitions for the write-only producer component.
 */

// =============================================================================
// PAYLOAD TYPES
// =============================================================================

/**
 * Valid metric payload structure
 * Strict validation required
 */
export interface MetricPayload {
  hostname: string;
  category: string;
  timestamp: number;
  metrics: Record<string, number>;
}

/**
 * Enriched metric message for RabbitMQ
 * Includes system-generated fields
 */
export interface EnrichedMetricMessage extends MetricPayload {
  id: string;                    // Deterministic hash
  ingest_timestamp: number;      // Server-side timestamp
  source_ip: string;             // Client IP address
  version: string;               // Schema version
}

// =============================================================================
// VALIDATION TYPES
// =============================================================================

export interface ValidationResult {
  valid: boolean;
  errors: ValidationError[];
  payload?: MetricPayload;
}

export interface ValidationError {
  field: string;
  message: string;
  value?: unknown;
}

// =============================================================================
// RABBITMQ TYPES
// =============================================================================

export interface RabbitMQConfig {
  host: string;
  port: number;
  username: string;
  password: string;
  vhost: string;
  exchange: string;
  exchangeType: string;
  confirmTimeout: number;
}

export interface PublishResult {
  success: boolean;
  messageId?: string;
  error?: string;
  retries: number;
  latencyMs: number;
}

export interface QueueInfo {
  name: string;
  messages: number;
  consumers: number;
}

// =============================================================================
// BACKPRESSURE TYPES
// =============================================================================

export type BackpressureLevel = 'normal' | 'warning' | 'throttle' | 'reject';

export interface BackpressureState {
  level: BackpressureLevel;
  queueDepth: number;
  threshold1: number;  // warning
  threshold2: number;  // throttle
  threshold3: number;  // reject
}

export interface ThrottleConfig {
  warningThreshold: number;    // θ1
  throttleThreshold: number;   // θ2
  rejectThreshold: number;     // θ3
  throttleDelayMs: number;
}

// =============================================================================
// METRICS TYPES
// =============================================================================

export interface InternalMetrics {
  // Counters
  httpRequestsTotal: number;
  httpRejectTotal: number;
  publishSuccessTotal: number;
  publishFailTotal: number;
  retryCount: number;
  
  // Gauges
  queueEstimate: number;
  activeConnections: number;
  
  // Histograms (simplified as averages)
  avgLatencyMs: number;
  avgPublishLatencyMs: number;
  
  // Timestamps
  startTime: number;
  lastRequestTime: number;
  lastPublishTime: number;
}

export interface MetricSnapshot extends InternalMetrics {
  uptimeSeconds: number;
  requestsPerSecond: number;
  publishSuccessRate: number;
}

// =============================================================================
// LOG TYPES
// =============================================================================

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

export interface StructuredLog {
  timestamp: string;
  level: LogLevel;
  message: string;
  correlationId: string;      // Message ID
  latencyMs?: number;
  hostname?: string;
  category?: string;
  timestamp_metric?: number;
  sourceIp?: string;
  queueDepth?: number;
  backpressureLevel?: string;
  error?: string;
  retryCount?: number;
  [key: string]: unknown;
}

// =============================================================================
// SERVER TYPES
// =============================================================================

export interface ServerConfig {
  port: number;
  host: string;
  maxPayloadSize: number;     // bytes
  requestTimeoutMs: number;
  shutdownTimeoutMs: number;
}

export interface RabbitMQConfig {
  url: string;
  exchange: string;
  exchangeType: string;
  queue: string;
  routingKeyPrefix: string;
  confirmMode: boolean;
  prefetch: number;
  retryBaseMs: number;
  retryMaxMs: number;
  retryAttempts: number;
  publishTimeoutMs: number;
}

export interface ThrottleConfig {
  warningThreshold: number;
  slowDownThreshold: number;
  rejectThreshold: number;
  slowDownDelayMs: number;
  slowDownFactor: number;
  queueSampleIntervalMs: number;
}

export interface AppConfig {
  server: ServerConfig;
  rabbitmq: RabbitMQConfig;
  backpressure: ThrottleConfig;
  version: string;
  logLevel: LogLevel;
}

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

// =============================================================================
// ERROR TYPES
// =============================================================================

export class ValidationError extends Error {
  constructor(
    public field: string,
    message: string,
    public value?: unknown
  ) {
    super(message);
    this.name = 'ValidationError';
  }
}

export class BackpressureError extends Error {
  constructor(
    public level: BackpressureLevel,
    public queueDepth: number
  ) {
    super(`Backpressure triggered: ${level} (queue depth: ${queueDepth})`);
    this.name = 'BackpressureError';
  }
}

export class PublishError extends Error {
  constructor(
    message: string,
    public retries: number,
    public originalError?: Error
  ) {
    super(message);
    this.name = 'PublishError';
  }
}
