/**
 * Structured Logger Module
 * ========================
 * JSON strict logging with correlation by message ID.
 * Optimized for observability and traceability.
 */

import type { LogLevel } from './types';

// =============================================================================
// LOGGER CONFIGURATION
// =============================================================================

interface LoggerConfig {
  level: LogLevel;
  service: string;
  version: string;
}

// Level priority for filtering
const LEVEL_PRIORITY: Record<LogLevel, number> = {
  debug: 0,
  info: 1,
  warn: 2,
  error: 3,
};

// =============================================================================
// LOG ENTRY STRUCTURE
// =============================================================================

interface LogEntry {
  timestamp: string;
  level: LogLevel;
  service: string;
  version: string;
  message: string;
  correlation_id?: string;
  duration_ms?: number;
  error?: {
    name: string;
    message: string;
    stack?: string;
  };
  [key: string]: unknown;
}

// =============================================================================
// LOGGER CLASS
// =============================================================================

export class Logger {
  private config: LoggerConfig;

  constructor(config: LoggerConfig) {
    this.config = config;
  }

  private shouldLog(level: LogLevel): boolean {
    return LEVEL_PRIORITY[level] >= LEVEL_PRIORITY[this.config.level];
  }

  private formatTimestamp(): string {
    return new Date().toISOString();
  }

  private write(entry: LogEntry): void {
    const output = JSON.stringify(entry);
    
    // Write to appropriate stream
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
  ): LogEntry {
    const entry: LogEntry = {
      timestamp: this.formatTimestamp(),
      level,
      service: this.config.service,
      version: this.config.version,
      message,
    };

    if (context) {
      // Extract special fields
      if (context.correlation_id) {
        entry.correlation_id = context.correlation_id as string;
        delete context.correlation_id;
      }
      if (context.duration_ms !== undefined) {
        entry.duration_ms = context.duration_ms as number;
        delete context.duration_ms;
      }
      if (context.error instanceof Error) {
        entry.error = {
          name: context.error.name,
          message: context.error.message,
          stack: context.error.stack,
        };
        delete context.error;
      }

      // Merge remaining context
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

  // Convenience method for request logging with timing
  logRequest(
    id: string,
    action: string,
    startTime: number,
    success: boolean,
    context?: Record<string, unknown>
  ): void {
    const durationMs = Date.now() - startTime;
    const level = success ? 'info' : 'error';
    
    this[level](`[REQUEST] ${action}`, {
      correlation_id: id,
      duration_ms: durationMs,
      success,
      ...context,
    });
  }

  // Convenience method for publish logging
  logPublish(
    id: string,
    hostname: string,
    category: string,
    success: boolean,
    retries: number,
    durationMs: number,
    error?: Error
  ): void {
    const level = success ? 'info' : 'error';
    
    this[level](`[PUBLISH] ${success ? 'SUCCESS' : 'FAILED'}`, {
      correlation_id: id,
      hostname,
      category,
      retries,
      duration_ms: durationMs,
      ...(error && { error }),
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
  _logger = new Logger({ level, service, version });
  return _logger;
}