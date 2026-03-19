/**
 * Configuration Module
 * ====================
 * Externalized configuration from environment variables.
 * All values have safe defaults and validation.
 */

import type { AppConfig, ServerConfig, RabbitMQConfig, ThrottleConfig } from './types';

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

function buildServerConfig(): ServerConfig {
  return {
    port: getEnvNumber('SERVER_PORT', 3000),
    host: getEnvString('SERVER_HOST', '0.0.0.0'),
    maxPayloadSize: getEnvNumber('MAX_PAYLOAD_SIZE', 1024 * 1024), // 1MB default
    requestTimeoutMs: getEnvNumber('REQUEST_TIMEOUT_MS', 30000),
    shutdownTimeoutMs: getEnvNumber('SHUTDOWN_TIMEOUT_MS', 30000),
  };
}

function buildRabbitMQConfig(): RabbitMQConfig {
  return {
    url: getEnvString('RABBITMQ_URL', 'amqp://localhost:5672'),
    exchange: getEnvString('RABBITMQ_EXCHANGE', 'metrics.exchange'),
    exchangeType: getEnvString('RABBITMQ_EXCHANGE_TYPE', 'topic'),
    queue: getEnvString('RABBITMQ_QUEUE', 'metrics.queue'),
    routingKeyPrefix: getEnvString('RABBITMQ_ROUTING_KEY_PREFIX', 'metrics'),
    confirmMode: getEnvBoolean('RABBITMQ_CONFIRM_MODE', true),
    prefetch: getEnvNumber('RABBITMQ_PREFETCH', 100),
    
    // Retry configuration
    retryBaseMs: getEnvNumber('RABBITMQ_RETRY_BASE_MS', 100),
    retryMaxMs: getEnvNumber('RABBITMQ_RETRY_MAX_MS', 5000),
    retryAttempts: getEnvNumber('RABBITMQ_RETRY_ATTEMPTS', 5),
    publishTimeoutMs: getEnvNumber('RABBITMQ_PUBLISH_TIMEOUT_MS', 10000),
  };
}

function buildThrottleConfig(): ThrottleConfig {
  return {
    // Queue depth thresholds
    warningThreshold: getEnvNumber('BACKPRESSURE_WARNING_THRESHOLD', 1000),
    slowDownThreshold: getEnvNumber('BACKPRESSURE_SLOWDOWN_THRESHOLD', 5000),
    rejectThreshold: getEnvNumber('BACKPRESSURE_REJECT_THRESHOLD', 10000),
    
    // Slow down parameters
    slowDownDelayMs: getEnvNumber('BACKPRESSURE_SLOWDOWN_DELAY_MS', 100),
    slowDownFactor: getEnvFloat('BACKPRESSURE_SLOWDOWN_FACTOR', 2.0),
    
    // Sampling
    queueSampleIntervalMs: getEnvNumber('QUEUE_SAMPLE_INTERVAL_MS', 1000),
  };
}

// =============================================================================
// MAIN CONFIGURATION EXPORT
// =============================================================================

export function buildConfig(): AppConfig {
  return {
    server: buildServerConfig(),
    rabbitmq: buildRabbitMQConfig(),
    backpressure: buildThrottleConfig(),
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

  // Server config validation
  if (config.server.port < 1 || config.server.port > 65535) {
    errors.push(`Invalid port: ${config.server.port}`);
  }
  if (config.server.maxPayloadSize < 1) {
    errors.push(`Invalid maxPayloadSize: ${config.server.maxPayloadSize}`);
  }

  // RabbitMQ config validation
  if (!config.rabbitmq.url) {
    errors.push('RabbitMQ URL is required');
  }
  if (!config.rabbitmq.exchange) {
    errors.push('RabbitMQ exchange is required');
  }
  if (config.rabbitmq.retryAttempts < 0) {
    errors.push(`Invalid retry attempts: ${config.rabbitmq.retryAttempts}`);
  }

  // Backpressure config validation
  const { warningThreshold, slowDownThreshold, rejectThreshold } = config.backpressure;
  if (warningThreshold >= slowDownThreshold) {
    errors.push('warningThreshold must be less than slowDownThreshold');
  }
  if (slowDownThreshold >= rejectThreshold) {
    errors.push('slowDownThreshold must be less than rejectThreshold');
  }

  if (errors.length > 0) {
    throw new Error(`Configuration validation failed:\n${errors.join('\n')}`);
  }
}

// =============================================================================
// CONFIGURATION DISPLAY (for startup logging)
// =============================================================================

export function configToString(config: AppConfig): string {
  return JSON.stringify({
    server: {
      port: config.server.port,
      host: config.server.host,
      maxPayloadSize: `${(config.server.maxPayloadSize / 1024).toFixed(1)}KB`,
    },
    rabbitmq: {
      url: config.rabbitmq.url.replace(/:[^:@]+@/, ':****@'), // Hide password
      exchange: config.rabbitmq.exchange,
      confirmMode: config.rabbitmq.confirmMode,
    },
    backpressure: {
      warning: config.backpressure.warningThreshold,
      slowDown: config.backpressure.slowDownThreshold,
      reject: config.backpressure.rejectThreshold,
    },
    version: config.version,
    logLevel: config.logLevel,
  }, null, 2);
}