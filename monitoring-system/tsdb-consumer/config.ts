/**
 * Configuration Module
 * ====================
 * Externalized configuration from environment variables.
 */

import type { AppConfig, RabbitMQConfig, TSDBClientConfig, BatchConfig, CircuitBreakerConfig, BackpressureConfig, WorkerPoolConfig, DLQConfig, ReconnectionConfig } from './types';

// =============================================================================
// ENVIRONMENT VARIABLE PARSING
// =============================================================================

function getEnvString(key: string, defaultValue: string): string {
  return process.env[key] ?? defaultValue;
}

function getEnvNumber(key: string, defaultValue: number): number {
  const value = process.env[key];
  if (value === undefined) return defaultValue;
  const parsed = parseInt(value, 10);
  if (isNaN(parsed)) {
    console.warn(`Invalid number for ${key}: ${value}, using default: ${defaultValue}`);
    return defaultValue;
  }
  return parsed;
}

function getEnvFloat(key: string, defaultValue: number): number {
  const value = process.env[key];
  if (value === undefined) return defaultValue;
  const parsed = parseFloat(value);
  if (isNaN(parsed)) {
    console.warn(`Invalid float for ${key}: ${value}, using default: ${defaultValue}`);
    return defaultValue;
  }
  return parsed;
}

function getEnvBoolean(key: string, defaultValue: boolean): boolean {
  const value = process.env[key];
  if (value === undefined) return defaultValue;
  return value.toLowerCase() === 'true' || value === '1';
}

// =============================================================================
// CONFIGURATION BUILDERS
// =============================================================================

function buildDLQConfig(): DLQConfig {
  return {
    enabled: getEnvBoolean('DLQ_ENABLED', true),
    exchange: getEnvString('DLQ_EXCHANGE', 'metrics.dlq.exchange'),
    routingKey: getEnvString('DLQ_ROUTING_KEY', 'metrics.dlq'),
    queue: getEnvString('DLQ_QUEUE', 'metrics.dlq.queue'),
    maxRetries: getEnvNumber('DLQ_MAX_RETRIES', 5),
  };
}

function buildReconnectionConfig(): ReconnectionConfig {
  return {
    initialDelayMs: getEnvNumber('RABBITMQ_RECONNECT_INITIAL_MS', 1000),
    maxDelayMs: getEnvNumber('RABBITMQ_RECONNECT_MAX_MS', 30000),
    maxAttempts: getEnvNumber('RABBITMQ_RECONNECT_ATTEMPTS', 10),
  };
}

function buildRabbitMQConfig(): RabbitMQConfig {
  return {
    url: getEnvString('RABBITMQ_URL', 'amqp://guest:guest@localhost:5672'),
    queue: getEnvString('RABBITMQ_QUEUE', 'metrics.queue'),
    exchange: getEnvString('RABBITMQ_EXCHANGE', 'metrics.exchange'),
    routingKey: getEnvString('RABBITMQ_ROUTING_KEY', 'metrics.#'),
    prefetch: getEnvNumber('RABBITMQ_PREFETCH', 100),
    dlq: buildDLQConfig(),
    reconnection: buildReconnectionConfig(),
  };
}

function buildTSDBClientConfig(): TSDBClientConfig {
  return {
    baseUrl: getEnvString('TSDB_URL', 'http://localhost:8000'),
    timeoutMs: getEnvNumber('TSDB_TIMEOUT_MS', 10000),
    maxConnections: getEnvNumber('TSDB_MAX_CONNECTIONS', 50),
    keepAlive: getEnvBoolean('TSDB_KEEP_ALIVE', true),
    retryAttempts: getEnvNumber('TSDB_RETRY_ATTEMPTS', 3),
  };
}

function buildBatchConfig(): BatchConfig {
  return {
    maxSize: getEnvNumber('BATCH_MAX_SIZE', 100),
    flushIntervalMs: getEnvNumber('BATCH_FLUSH_INTERVAL_MS', 50),
    timeoutMs: getEnvNumber('BATCH_TIMEOUT_MS', 5000),
  };
}

function buildCircuitBreakerConfig(): CircuitBreakerConfig {
  return {
    failureThreshold: getEnvNumber('CIRCUIT_FAILURE_THRESHOLD', 5),
    successThreshold: getEnvNumber('CIRCUIT_SUCCESS_THRESHOLD', 3),
    openTimeoutMs: getEnvNumber('CIRCUIT_OPEN_TIMEOUT_MS', 30000),
    halfOpenMaxCalls: getEnvNumber('CIRCUIT_HALF_OPEN_MAX_CALLS', 3),
  };
}

function buildBackpressureConfig(): BackpressureConfig {
  return {
    highLatencyThresholdMs: getEnvNumber('BACKPRESSURE_LATENCY_THRESHOLD_MS', 500),
    highErrorRateThreshold: getEnvFloat('BACKPRESSURE_ERROR_RATE_THRESHOLD', 0.1),
    slowDownFactor: getEnvFloat('BACKPRESSURE_SLOWDOWN_FACTOR', 0.5),
    pauseThreshold: getEnvNumber('BACKPRESSURE_PAUSE_THRESHOLD', 10),
    resumeThreshold: getEnvNumber('BACKPRESSURE_RESUME_THRESHOLD', 3),
  };
}

function buildWorkerPoolConfig(): WorkerPoolConfig {
  return {
    minWorkers: getEnvNumber('WORKER_MIN', 2),
    maxWorkers: getEnvNumber('WORKER_MAX', 10),
    queueSize: getEnvNumber('WORKER_QUEUE_SIZE', 1000),
    idleTimeoutMs: getEnvNumber('WORKER_IDLE_TIMEOUT_MS', 60000),
  };
}

// =============================================================================
// MAIN CONFIGURATION EXPORT
// =============================================================================

export function buildConfig(): AppConfig {
  return {
    rabbitmq: buildRabbitMQConfig(),
    tsdb: buildTSDBClientConfig(),
    batch: buildBatchConfig(),
    circuitBreaker: buildCircuitBreakerConfig(),
    backpressure: buildBackpressureConfig(),
    workers: buildWorkerPoolConfig(),
    version: getEnvString('APP_VERSION', '1.0.0'),
    logLevel: getEnvString('LOG_LEVEL', 'info') as 'debug' | 'info' | 'warn' | 'error',
  };
}

// Singleton configuration instance
let _config: AppConfig | null = null;

export function getConfig(): AppConfig {
  if (!_config) {
    _config = buildConfig();
  }
  return _config;
}

// =============================================================================
// CONFIGURATION VALIDATION
// =============================================================================

export function validateConfig(config: AppConfig): void {
  const errors: string[] = [];

  // RabbitMQ config validation
  if (!config.rabbitmq.url) {
    errors.push('RabbitMQ URL is required');
  }
  if (config.rabbitmq.prefetch < 1) {
    errors.push(`Invalid prefetch: ${config.rabbitmq.prefetch}`);
  }
  if (config.rabbitmq.dlq.maxRetries < 0) {
    errors.push(`Invalid max retries: ${config.rabbitmq.dlq.maxRetries}`);
  }

  // TSDB config validation
  if (!config.tsdb.baseUrl) {
    errors.push('TSDB URL is required');
  }
  if (config.tsdb.timeoutMs < 100) {
    errors.push(`TSDB timeout too low: ${config.tsdb.timeoutMs}`);
  }

  // Batch config validation
  if (config.batch.maxSize < 1) {
    errors.push(`Invalid batch max size: ${config.batch.maxSize}`);
  }
  if (config.batch.flushIntervalMs < 1) {
    errors.push(`Invalid flush interval: ${config.batch.flushIntervalMs}`);
  }

  // Circuit breaker config validation
  if (config.circuitBreaker.failureThreshold < 1) {
    errors.push(`Invalid failure threshold: ${config.circuitBreaker.failureThreshold}`);
  }

  // Worker pool validation
  if (config.workers.minWorkers < 1) {
    errors.push(`Invalid min workers: ${config.workers.minWorkers}`);
  }
  if (config.workers.maxWorkers < config.workers.minWorkers) {
    errors.push('maxWorkers must be >= minWorkers');
  }

  if (errors.length > 0) {
    throw new Error(`Configuration validation failed:\n${errors.join('\n')}`);
  }
}

// =============================================================================
// CONFIGURATION DISPLAY
// =============================================================================

export function configToString(config: AppConfig): string {
  return JSON.stringify({
    rabbitmq: {
      url: config.rabbitmq.url.replace(/:[^:@]+@/, ':****@'),
      queue: config.rabbitmq.queue,
      prefetch: config.rabbitmq.prefetch,
      dlq_enabled: config.rabbitmq.dlq.enabled,
    },
    tsdb: {
      baseUrl: config.tsdb.baseUrl,
      timeout: `${config.tsdb.timeoutMs}ms`,
      maxConnections: config.tsdb.maxConnections,
    },
    batch: {
      maxSize: config.batch.maxSize,
      flushInterval: `${config.batch.flushIntervalMs}ms`,
    },
    circuitBreaker: {
      failureThreshold: config.circuitBreaker.failureThreshold,
      openTimeout: `${config.circuitBreaker.openTimeoutMs}ms`,
    },
    workers: {
      min: config.workers.minWorkers,
      max: config.workers.maxWorkers,
    },
    version: config.version,
    logLevel: config.logLevel,
  }, null, 2);
}
