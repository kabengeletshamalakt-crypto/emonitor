/**
 * HTTP Server - Write-Only Producer
 * ==================================
 * Strict POST-only interface for metric ingestion.
 * 
 * Pipeline: HTTP → Validate → ID → Enrich → Publish → RabbitMQ
 * 
 * No read operations, no ambiguity.
 */

import http from 'http';
import type { IncomingMessage, ServerResponse } from 'http';
import { getConfig, validateConfig } from './config';
import { initLogger, getLogger } from './logger';
import { validatePayload, validateContentType, validatePayloadSize } from './validator';
import { generateId, generateRoutingKey } from './id-generator';
import { initPublisher, getPublisher } from './publisher';
import { initBackpressureController, getBackpressureController, BackpressureLevel, delay } from './backpressure';
import { getMetrics, MetricNames, recordHttpRequest } from './metrics';
import type { MetricPayload, EnrichedMetricMessage } from './types';

// =============================================================================
// SHUTDOWN STATE
// =============================================================================

interface ShutdownState {
  isShuttingDown: boolean;
  activeRequests: number;
  pendingFlush: boolean;
}

const shutdownState: ShutdownState = {
  isShuttingDown: false,
  activeRequests: 0,
  pendingFlush: false,
};

// =============================================================================
// HTTP SERVER
// =============================================================================

export async function createServer(): Promise<http.Server> {
  // Initialize configuration
  const config = getConfig();
  validateConfig(config);

  // Initialize logger
  const logger = initLogger(config.logLevel, 'http-listener', config.version);
  logger.info('[STARTUP] Initializing HTTP listener...', {
    config: JSON.stringify({
      server: config.server,
      backpressure: config.backpressure,
    }),
  });

  // Initialize components
  initBackpressureController(config.backpressure);
  initPublisher(config.rabbitmq);

  // Connect to RabbitMQ
  try {
    await getPublisher().connect();
    logger.info('[STARTUP] Connected to RabbitMQ');
  } catch (error) {
    logger.error('[STARTUP] Failed to connect to RabbitMQ', { error });
    throw error;
  }

  // Create HTTP server
  const server = http.createServer(async (req: IncomingMessage, res: ServerResponse) => {
    await handleRequest(req, res, config);
  });

  // Configure server timeouts
  server.timeout = config.server.requestTimeoutMs;
  server.headersTimeout = config.server.requestTimeoutMs + 1000;
  server.maxHeadersCount = 100;

  return server;
}

// =============================================================================
// REQUEST HANDLER
// =============================================================================

async function handleRequest(
  req: IncomingMessage,
  res: ServerResponse,
  config: ReturnType<typeof getConfig>
): Promise<void> {
  const startTime = Date.now();
  const clientIp = getClientIp(req);
  
  // Track active requests for graceful shutdown
  shutdownState.activeRequests++;

  // Generate request ID for correlation
  const requestId = generateRequestId();

  try {
    const logger = getLogger();

    // Check shutdown state
    if (shutdownState.isShuttingDown) {
      sendResponse(res, 503, {
        error: 'Service Unavailable',
        message: 'Server is shutting down',
        request_id: requestId,
      });
      recordHttpRequest(false, 503, Date.now() - startTime);
      return;
    }

    // Only allow POST to /ingest/metrics
    if (req.method !== 'POST') {
      logger.warn('[REQUEST] Method not allowed', {
        correlation_id: requestId,
        method: req.method,
        path: req.url,
        source_ip: clientIp,
      });
      sendResponse(res, 405, {
        error: 'Method Not Allowed',
        message: 'Only POST requests are accepted',
        allowed_methods: ['POST'],
        request_id: requestId,
      });
      getMetrics().incrementCounter(MetricNames.HTTP_REJECT_TOTAL, { reason: 'method_not_allowed' });
      recordHttpRequest(false, 405, Date.now() - startTime);
      return;
    }

    // Validate path
    if (req.url !== '/ingest/metrics') {
      // Allow health and metrics endpoints
      if (req.url === '/health') {
        handleHealthCheck(res);
        recordHttpRequest(true, 200, Date.now() - startTime);
        return;
      }
      if (req.url === '/metrics') {
        handleMetricsEndpoint(res);
        recordHttpRequest(true, 200, Date.now() - startTime);
        return;
      }

      logger.warn('[REQUEST] Path not found', {
        correlation_id: requestId,
        path: req.url,
        source_ip: clientIp,
      });
      sendResponse(res, 404, {
        error: 'Not Found',
        message: 'Only /ingest/metrics endpoint is available',
        request_id: requestId,
      });
      getMetrics().incrementCounter(MetricNames.HTTP_REJECT_TOTAL, { reason: 'not_found' });
      recordHttpRequest(false, 404, Date.now() - startTime);
      return;
    }

    // Check Content-Type
    const contentType = req.headers['content-type'];
    if (!validateContentType(contentType)) {
      logger.warn('[REQUEST] Invalid content type', {
        correlation_id: requestId,
        content_type: contentType,
        source_ip: clientIp,
      });
      sendResponse(res, 400, {
        error: 'Bad Request',
        message: 'Content-Type must be application/json',
        request_id: requestId,
      });
      getMetrics().incrementCounter(MetricNames.HTTP_REJECT_TOTAL, { reason: 'invalid_content_type' });
      recordHttpRequest(false, 400, Date.now() - startTime);
      return;
    }

    // Check Content-Length
    const contentLength = req.headers['content-length'];
    const sizeValidation = validatePayloadSize(contentLength, config.server.maxPayloadSize);
    if (!sizeValidation.valid) {
      logger.warn('[REQUEST] Payload too large', {
        correlation_id: requestId,
        content_length: contentLength,
        max_size: config.server.maxPayloadSize,
        source_ip: clientIp,
      });
      sendResponse(res, 413, {
        error: 'Payload Too Large',
        message: `Maximum payload size is ${config.server.maxPayloadSize} bytes`,
        request_id: requestId,
      });
      getMetrics().incrementCounter(MetricNames.HTTP_REJECT_TOTAL, { reason: 'payload_too_large' });
      recordHttpRequest(false, 413, Date.now() - startTime);
      return;
    }

    // Check backpressure
    const backpressure = getBackpressureController();
    const bpCheck = backpressure.check();

    if (bpCheck.shouldReject) {
      logger.warn('[REQUEST] Backpressure reject', {
        correlation_id: requestId,
        level: bpCheck.level,
        queue_depth: backpressure.getQueueDepth(),
        source_ip: clientIp,
      });
      sendResponse(res, 429, {
        error: 'Too Many Requests',
        message: 'Service temporarily unavailable due to high load',
        retry_after_ms: 1000,
        request_id: requestId,
      });
      getMetrics().incrementCounter(MetricNames.HTTP_REJECT_TOTAL, { reason: 'backpressure' });
      recordHttpRequest(false, 429, Date.now() - startTime);
      return;
    }

    // Apply slowdown delay if needed
    if (bpCheck.delayMs > 0) {
      logger.info('[REQUEST] Backpressure slowdown', {
        correlation_id: requestId,
        delay_ms: bpCheck.delayMs,
        level: bpCheck.level,
      });
      await delay(bpCheck.delayMs);
    }

    // Read and parse body
    const body = await readBody(req, config.server.maxPayloadSize);

    // Validate payload
    const validation = validatePayload(body);
    if (!validation.valid) {
      logger.warn('[REQUEST] Validation failed', {
        correlation_id: requestId,
        errors: validation.errors,
        source_ip: clientIp,
      });
      sendResponse(res, 400, {
        error: 'Bad Request',
        message: 'Payload validation failed',
        details: validation.errors,
        request_id: requestId,
      });
      getMetrics().incrementCounter(MetricNames.HTTP_REJECT_TOTAL, { reason: 'validation_failed' });
      recordHttpRequest(false, 400, Date.now() - startTime);
      return;
    }

    const payload = validation.payload!;

    // Generate deterministic ID
    const messageId = generateId(payload);
    const routingKey = generateRoutingKey(
      payload.hostname,
      payload.category,
      config.rabbitmq.routingKeyPrefix
    );

    // Enrich message
    const enrichedMessage: EnrichedMetricMessage = {
      ...payload,
      id: messageId,
      ingest_timestamp: Math.floor(Date.now() / 1000),
      source_ip: clientIp,
      version: config.version,
    };

    logger.info('[REQUEST] Processing metric', {
      correlation_id: requestId,
      message_id: messageId,
      hostname: payload.hostname,
      category: payload.category,
      timestamp: payload.timestamp,
      source_ip: clientIp,
    });

    // Publish to RabbitMQ
    const publisher = getPublisher();
    try {
      await publisher.publish(enrichedMessage, routingKey);

      const durationMs = Date.now() - startTime;
      logger.info('[REQUEST] Published successfully', {
        correlation_id: requestId,
        message_id: messageId,
        duration_ms: durationMs,
      });

      sendResponse(res, 200, {
        status: 'accepted',
        message_id: messageId,
        routing_key: routingKey,
        ingest_timestamp: enrichedMessage.ingest_timestamp,
        request_id: requestId,
      });

      recordHttpRequest(true, 200, durationMs);

      // Update queue depth estimate for backpressure
      const queueDepth = await publisher.getQueueDepth();
      backpressure.updateQueueState(queueDepth);

    } catch (error) {
      const durationMs = Date.now() - startTime;
      logger.error('[REQUEST] Publish failed', {
        correlation_id: requestId,
        message_id: messageId,
        duration_ms: durationMs,
        error,
      });

      sendResponse(res, 500, {
        error: 'Internal Server Error',
        message: 'Failed to publish message',
        message_id: messageId,
        request_id: requestId,
      });

      recordHttpRequest(false, 500, durationMs);
    }

  } catch (error) {
    const logger = getLogger();
    logger.error('[REQUEST] Unexpected error', {
      correlation_id: requestId,
      error,
      source_ip: clientIp,
    });

    sendResponse(res, 500, {
      error: 'Internal Server Error',
      message: 'An unexpected error occurred',
      request_id: requestId,
    });

    recordHttpRequest(false, 500, Date.now() - startTime);
  } finally {
    shutdownState.activeRequests--;
  }
}

// =============================================================================
// HELPER FUNCTIONS
// =============================================================================

function sendResponse(
  res: ServerResponse,
  statusCode: number,
  body: object
): void {
  res.writeHead(statusCode, {
    'Content-Type': 'application/json',
    'X-Request-Id': body.request_id as string,
  });
  res.end(JSON.stringify(body));
}

async function readBody(
  req: IncomingMessage,
  maxSize: number
): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;

    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > maxSize) {
        req.destroy();
        reject(new Error('Payload too large'));
        return;
      }
      chunks.push(chunk);
    });

    req.on('end', () => {
      try {
        const body = Buffer.concat(chunks).toString('utf8');
        if (!body) {
          resolve({});
          return;
        }
        resolve(JSON.parse(body));
      } catch (error) {
        reject(new Error('Invalid JSON'));
      }
    });

    req.on('error', reject);
  });
}

function getClientIp(req: IncomingMessage): string {
  const forwarded = req.headers['x-forwarded-for'];
  if (typeof forwarded === 'string') {
    return forwarded.split(',')[0].trim();
  }
  return req.socket.remoteAddress ?? 'unknown';
}

function generateRequestId(): string {
  return `${Date.now()}-${Math.random().toString(36).substring(2, 11)}`;
}

function handleHealthCheck(res: ServerResponse): void {
  const publisher = getPublisher();
  const stats = publisher.getStats();

  sendResponse(res, 200, {
    status: 'healthy',
    connected: stats.isConnected,
    timestamp: new Date().toISOString(),
  });
}

function handleMetricsEndpoint(res: ServerResponse): void {
  const metrics = getMetrics();
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end(metrics.toPrometheusFormat());
}

// =============================================================================
// GRACEFUL SHUTDOWN
// =============================================================================

export async function gracefulShutdown(
  server: http.Server,
  timeoutMs: number
): Promise<void> {
  const logger = getLogger();
  logger.info('[SHUTDOWN] Initiating graceful shutdown...');

  shutdownState.isShuttingDown = true;

  // Stop accepting new connections
  server.close(() => {
    logger.info('[SHUTDOWN] HTTP server closed');
  });

  // Wait for active requests to complete
  const startTime = Date.now();
  while (shutdownState.activeRequests > 0) {
    if (Date.now() - startTime > timeoutMs) {
      logger.warn('[SHUTDOWN] Timeout waiting for active requests', {
        active_requests: shutdownState.activeRequests,
      });
      break;
    }
    await delay(100);
  }

  // Flush pending messages and close publisher
  const publisher = getPublisher();
  await publisher.close();

  logger.info('[SHUTDOWN] Graceful shutdown complete');
}

// =============================================================================
// MAIN ENTRY POINT
// =============================================================================

async function main(): Promise<void> {
  const config = getConfig();
  const logger = getLogger();

  const server = await createServer();

  // Start listening
  server.listen(config.server.port, config.server.host, () => {
    logger.info('[STARTUP] HTTP listener started', {
      host: config.server.host,
      port: config.server.port,
      endpoints: {
        ingest: 'POST /ingest/metrics',
        health: 'GET /health',
        metrics: 'GET /metrics',
      },
    });
  });

  // Setup signal handlers
  const signals = ['SIGTERM', 'SIGINT'];
  for (const signal of signals) {
    process.on(signal, async () => {
      logger.info(`[SHUTDOWN] Received ${signal}`);
      await gracefulShutdown(server, config.server.shutdownTimeoutMs);
      process.exit(0);
    });
  }

  // Handle uncaught exceptions
  process.on('uncaughtException', (error) => {
    logger.error('[FATAL] Uncaught exception', { error });
    process.exit(1);
  });

  process.on('unhandledRejection', (reason) => {
    logger.error('[FATAL] Unhandled rejection', { reason });
    process.exit(1);
  });
}

// Run if called directly
if (require.main === module) {
  main().catch((error) => {
    console.error('Fatal error:', error);
    process.exit(1);
  });
}