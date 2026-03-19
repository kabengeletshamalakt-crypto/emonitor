/**
 * Structured Logger Module
 * ========================
 * JSON strict logging for observability.
 */

import type { LogLevel, StructuredLog } from './types';

// =============================================================================
// LEVEL PRIORITY
// =============================================================================

const LEVEL_PRIORITY: Record<LogLevel, number> = {
  debug: 0,
  info: 1,
  warn: 2,
  error: 3,
};

// =============================================================================
// LOGGER CLASS
// =============================================================================

export class Logger {
  private level: LogLevel;
  private service: string;
  private version: string;

  constructor(level: LogLevel, service: string, version: string) {
    this.level = level;
    this.service = service;
    this.version = version;
  }

  private shouldLog(level: LogLevel): boolean {
    return LEVEL_PRIORITY[level] >= LEVEL_PRIORITY[this.level];
  }

  private formatTimestamp(): string {
    return new Date().toISOString();
  }

  private write(entry: StructuredLog): void {
    const output = JSON.stringify(entry);
    if (entry.level === 'error') {
      process.stderr.write(output + '\n');
    } else {
      process.stdout.write(output + '\n');
    }
  }

  private createEntry(
    level: LogLevel,
    message: string,
    context?: Record<string, unknown>
  ): StructuredLog {
    const entry: StructuredLog = {
      timestamp: this.formatTimestamp(),
      level,
      service: this.service,
      version: this.version,
      message,
    };

    if (context) {
      if (context.correlation_id) {
        entry.correlation_id = context.correlation_id as string;
        delete context.correlation_id;
      }
      if (context.message_id) {
        entry.message_id = context.message_id as string;
        delete context.message_id;
      }
      if (context.latency_ms !== undefined) {
        entry.latency_ms = context.latency_ms as number;
        delete context.latency_ms;
      }
      if (context.retry_count !== undefined) {
        entry.retry_count = context.retry_count as number;
        delete context.retry_count;
      }
      if (context.batch_size !== undefined) {
        entry.batch_size = context.batch_size as number;
        delete context.batch_size;
      }
      if (context.error instanceof Error) {
        entry.error = {
          name: context.error.name,
          message: context.error.message,
          stack: context.error.stack,
        };
        delete context.error;
      }
      Object.assign(entry, context);
    }

    return entry;
  }

  debug(message: string, context?: Record<string, unknown>): void {
    if (this.shouldLog('debug')) {
      this.write(this.createEntry('debug', message, context));
    }
  }

  info(message: string, context?: Record<string, unknown>): void {
    if (this.shouldLog('info')) {
      this.write(this.createEntry('info', message, context));
    }
  }

  warn(message: string, context?: Record<string, unknown>): void {
    if (this.shouldLog('warn')) {
      this.write(this.createEntry('warn', message, context));
    }
  }

  error(message: string, context?: Record<string, unknown>): void {
    if (this.shouldLog('error')) {
      this.write(this.createEntry('error', message, context));
    }
  }

  // Convenience method for message processing logging
  logMessage(
    id: string,
    action: string,
    success: boolean,
    context?: Record<string, unknown>
  ): void {
    const level = success ? 'info' : 'error';
    this[level](`[MESSAGE] ${action}`, {
      message_id: id,
      success,
      ...context,
    });
  }

  // Convenience method for batch logging
  logBatch(
    batchSize: number,
    success: boolean,
    latencyMs: number,
    context?: Record<string, unknown>
  ): void {
    const level = success ? 'info' : 'warn';
    this[level](`[BATCH] ${success ? 'SUCCESS' : 'FAILED'}`, {
      batch_size: batchSize,
      latency_ms: latencyMs,
      success,
      ...context,
    });
  }
}

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _logger: Logger | null = null;

export function getLogger(): Logger {
  if (!_logger) {
    throw new Error('Logger not initialized. Call initLogger first.');
  }
  return _logger;
}

export function initLogger(level: LogLevel, service: string, version: string): Logger {
  _logger = new Logger(level, service, version);
  return _logger;
}