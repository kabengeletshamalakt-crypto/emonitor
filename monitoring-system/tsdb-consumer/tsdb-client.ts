/**
 * TSDB HTTP Client
 * =================
 * HTTP client for TSDB API with connection pooling and retries.
 */

import http, { Agent, IncomingMessage } from 'http';
import https from 'https';
import type { TSDBClientConfig, TSDBMetricPayload, TSDBBatchPayload, TSDBResponse, HttpResponse } from './types';
import { getLogger } from './logger';
import { getMetrics, MetricNames, recordTSDBCall } from './metrics';
import { getCircuitBreaker } from './circuit-breaker';
import { TSDBError } from './types';

// =============================================================================
// CONNECTION POOL
// =============================================================================

interface ConnectionPool {
  httpAgent: Agent;
  httpsAgent: https.Agent;
}

function createConnectionPool(config: TSDBClientConfig): ConnectionPool {
  return {
    httpAgent: new http.Agent({
      keepAlive: config.keepAlive,
      maxSockets: config.maxConnections,
      maxFreeSockets: Math.floor(config.maxConnections / 2),
      timeout: config.timeoutMs,
    }),
    httpsAgent: new https.Agent({
      keepAlive: config.keepAlive,
      maxSockets: config.maxConnections,
      maxFreeSockets: Math.floor(config.maxConnections / 2),
      timeout: config.timeoutMs,
    }),
  };
}

// =============================================================================
// TSDB CLIENT CLASS
// =============================================================================

export class TSDBClient {
  private config: TSDBClientConfig;
  private pool: ConnectionPool;
  private baseUrl: URL;
  private readonly logger = getLogger();

  constructor(config: TSDBClientConfig) {
    this.config = config;
    this.baseUrl = new URL(config.baseUrl);
    this.pool = createConnectionPool(config);
  }

  /**
   * Ingest a single metric point.
   * Uses overwrite=true for idempotence.
   */
  async ingestMetric(payload: TSDBMetricPayload): Promise<TSDBResponse> {
    const path = '/api/v1/ingest/metrics?overwrite=true';
    return this.request('POST', path, payload);
  }

  /**
   * Ingest a batch of metric points.
   * Uses overwrite=true for idempotence.
   */
  async ingestBatch(payload: TSDBBatchPayload): Promise<TSDBResponse> {
    const path = '/api/v1/ingest/batch?overwrite=true';
    return this.request('POST', path, payload);
  }

  /**
   * Health check.
   */
  async healthCheck(): Promise<boolean> {
    try {
      const response = await this.request('GET', '/api/v1/health', undefined);
      return response.status === 'healthy' || response.status === 'stored';
    } catch {
      return false;
    }
  }

  /**
   * Main request method with circuit breaker and metrics.
   */
  private async request(
    method: 'GET' | 'POST',
    path: string,
    body?: unknown
  ): Promise<TSDBResponse> {
    const circuitBreaker = getCircuitBreaker();
    
    // Check circuit breaker
    if (!circuitBreaker.canExecute()) {
      throw new TSDBError('Circuit breaker is open', 503, true);
    }

    const startTime = Date.now();
    let lastError: Error | null = null;
    let attempts = 0;

    for (let attempt = 0; attempt <= this.config.retryAttempts; attempt++) {
      attempts = attempt;

      try {
        const response = await this.executeRequest(method, path, body);
        const latencyMs = Date.now() - startTime;

        // Record success
        recordTSDBCall(true, latencyMs, response.statusCode);

        // Handle response
        if (response.statusCode >= 200 && response.statusCode < 300) {
          circuitBreaker.execute(() => Promise.resolve());
          return response.body as TSDBResponse;
        }

        // Handle client errors (4xx) - don't retry
        if (response.statusCode >= 400 && response.statusCode < 500) {
          circuitBreaker.execute(() => Promise.resolve());
          throw new TSDBError(
            `TSDB client error: ${response.statusCode}`,
            response.statusCode,
            false // Not retryable
          );
        }

        // Handle server errors (5xx) - retry
        throw new TSDBError(
          `TSDB server error: ${response.statusCode}`,
          response.statusCode,
          true // Retryable
        );

      } catch (error) {
        lastError = error as Error;

        if (error instanceof TSDBError && !error.retryable) {
          throw error;
        }

        if (attempt < this.config.retryAttempts) {
          const delayMs = this.calculateBackoff(attempt);
          this.logger.warn('[TSDB] Request failed, retrying...', {
            attempt: attempt + 1,
            delay_ms: delayMs,
            error: lastError.message,
          });
          await this.sleep(delayMs);
        }
      }
    }

    // All retries exhausted
    const latencyMs = Date.now() - startTime;
    recordTSDBCall(false, latencyMs, 0);

    try {
      circuitBreaker.execute(() => Promise.reject(lastError));
    } catch {
      // Circuit breaker state updated
    }

    throw new TSDBError(
      `TSDB request failed after ${attempts} attempts: ${lastError?.message}`,
      0,
      true
    );
  }

  /**
   * Execute HTTP request with connection pool.
   */
  private async executeRequest(
    method: 'GET' | 'POST',
    path: string,
    body?: unknown
  ): Promise<HttpResponse> {
    return new Promise((resolve, reject) => {
      const agent = this.baseUrl.protocol === 'https:' 
        ? this.pool.httpsAgent 
        : this.pool.httpAgent;

      const options = {
        hostname: this.baseUrl.hostname,
        port: this.baseUrl.port || (this.baseUrl.protocol === 'https:' ? 443 : 80),
        path,
        method,
        headers: {
          'Content-Type': 'application/json',
          'Accept': 'application/json',
          'Connection': 'keep-alive',
        },
        agent,
        timeout: this.config.timeoutMs,
      };

      const startTime = Date.now();

      const req = (this.baseUrl.protocol === 'https:' ? https : http).request(
        options,
        (res: IncomingMessage) => {
          const chunks: Buffer[] = [];

          res.on('data', (chunk: Buffer) => chunks.push(chunk));
          res.on('end', () => {
            const responseBody = Buffer.concat(chunks).toString('utf8');
            let parsedBody: unknown;

            try {
              parsedBody = responseBody ? JSON.parse(responseBody) : {};
            } catch {
              parsedBody = { raw: responseBody };
            }

            resolve({
              statusCode: res.statusCode ?? 0,
              headers: res.headers as Record<string, string>,
              body: parsedBody,
              latencyMs: Date.now() - startTime,
            });
          });
        }
      );

      req.on('error', (error: Error) => {
        reject(new TSDBError(`HTTP request error: ${error.message}`, 0, true));
      });

      req.on('timeout', () => {
        req.destroy();
        reject(new TSDBError('Request timeout', 0, true));
      });

      if (body) {
        req.write(JSON.stringify(body));
      }

      req.end();
    });
  }

  /**
   * Calculate exponential backoff delay.
   */
  private calculateBackoff(attempt: number): number {
    const base = 100;
    const max = 5000;
    const delay = base * Math.pow(2, attempt);
    // Add jitter (±10%)
    const jitter = delay * 0.1 * (Math.random() * 2 - 1);
    return Math.min(delay + jitter, max);
  }

  /**
   * Sleep utility.
   */
  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * Close connections.
   */
  close(): void {
    this.pool.httpAgent.destroy();
    this.pool.httpsAgent.destroy();
    this.logger.info('[TSDB] Connection pool closed');
  }
}

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _client: TSDBClient | null = null;

export function getTSDBClient(): TSDBClient {
  if (!_client) {
    throw new Error('TSDBClient not initialized. Call initTSDBClient first.');
  }
  return _client;
}

export function initTSDBClient(config: TSDBClientConfig): TSDBClient {
  _client = new TSDBClient(config);
  return _client;
}