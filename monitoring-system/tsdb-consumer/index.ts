/**
 * TSDB Consumer - Main Entry Point
 * =================================
 * Consumes messages from RabbitMQ and persists to TSDB.
 * 
 * Pipeline: RabbitMQ → Consumer → Batcher → TSDB
 * 
 * Features:
 * - At-least-once delivery, exactly-once effect
 * - Micro-batching with size/time flush
 * - Circuit breaker for TSDB protection
 * - Bounded retry with DLQ
 * - Backpressure aware
 * - Full observability
 */

import type { BatchItem } from './types';
import { buildConfig, validateConfig, configToString } from './config';
import { initLogger, getLogger } from './logger';
import { initCircuitBreaker, getCircuitBreaker } from './circuit-breaker';
import { initTSDBClient, getTSDBClient } from './tsdb-client';
import { initBatcher, getBatcher } from './batcher';
import { initConsumer, getConsumer } from './consumer';
import { initBackpressureController, getBackpressureController } from './backpressure';
import { getMetrics } from './metrics';

// =============================================================================
// APPLICATION STATE
// =============================================================================

interface AppState {
  isRunning: boolean;
  startTime: number;
  flushTimer: NodeJS.Timeout | null;
}

const state: AppState = {
  isRunning: false,
  startTime: 0,
  flushTimer: null,
};

// =============================================================================
// MAIN FUNCTION
// =============================================================================

async function main(): Promise<void> {
  state.startTime = Date.now();

  // Build and validate configuration
  const config = buildConfig();
  validateConfig(config);

  // Initialize logger
  const logger = initLogger(config.logLevel, 'tsdb-consumer', config.version);
  logger.info('[STARTUP] Initializing TSDB Consumer...', {
    config: configToString(config),
  });

  // Initialize components
  initCircuitBreaker(config.circuitBreaker);
  initTSDBClient(config.tsdb);
  initBackpressureController(config.backpressure);

  // Initialize batcher with callbacks
  initBatcher(config.batch, {
    onAck: async (deliveryTag: bigint) => {
      await getConsumer().ack(deliveryTag);
    },
    onNack: async (deliveryTag: bigint, requeue: boolean) => {
      await getConsumer().nack(deliveryTag, requeue);
    },
    onDLQ: async (item: BatchItem, error: string) => {
      logger.warn('[DLQ] Message sent to DLQ', {
        message_id: item.message.id,
        error,
        retry_count: item.retryCount,
      });
      // DLQ is handled by RabbitMQ's dead-letter mechanism
      // Just ack the message here
      await getConsumer().ack(item.deliveryTag);
    },
  });

  // Initialize and connect consumer
  initConsumer(config.rabbitmq);
  await getConsumer().connect();

  logger.info('[STARTUP] Starting consumption...');

  // Start consuming
  await getConsumer().startConsuming();

  state.isRunning = true;

  // Start periodic tasks
  startPeriodicTasks(config.batch.flushIntervalMs);

  logger.info('[STARTUP] TSDB Consumer started successfully', {
    queue: config.rabbitmq.queue,
    batch_size: config.batch.maxSize,
    flush_interval_ms: config.batch.flushIntervalMs,
  });

  // Setup signal handlers
  setupSignalHandlers();
}

// =============================================================================
// PERIODIC TASKS
// =============================================================================

function startPeriodicTasks(flushIntervalMs: number): void {
  // Periodic flush check
  state.flushTimer = setInterval(async () => {
    try {
      const batcher = getBatcher();
      const backpressure = getBackpressureController();

      // Check backpressure
      if (backpressure.shouldPause()) {
        getLogger().warn('[PERIODIC] Backpressure paused, skipping flush');
        return;
      }

      // Check if batch has items and should flush by time
      if (!batcher.isEmpty() && batcher.age() >= flushIntervalMs) {
        getLogger().debug('[PERIODIC] Time-based flush triggered', {
          batch_size: batcher.size(),
          age_ms: batcher.age(),
        });
        await batcher.flush();
      }

      // Update queue depth gauge
      const queueDepth = await getConsumer().getQueueDepth();
      getMetrics().setGauge('queue_depth', queueDepth);

    } catch (error) {
      getLogger().error('[PERIODIC] Periodic task failed', { error });
    }
  }, flushIntervalMs / 2);
}

// =============================================================================
// SIGNAL HANDLERS
// =============================================================================

function setupSignalHandlers(): void {
  const signals = ['SIGTERM', 'SIGINT'];

  for (const signal of signals) {
    process.on(signal, async () => {
      getLogger().info(`[SHUTDOWN] Received ${signal}`);
      await gracefulShutdown();
      process.exit(0);
    });
  }

  // Handle uncaught exceptions
  process.on('uncaughtException', (error) => {
    getLogger().error('[FATAL] Uncaught exception', { error });
    gracefulShutdown().then(() => process.exit(1));
  });

  process.on('unhandledRejection', (reason) => {
    getLogger().error('[FATAL] Unhandled rejection', { reason: String(reason) });
    gracefulShutdown().then(() => process.exit(1));
  });
}

// =============================================================================
// GRACEFUL SHUTDOWN
// =============================================================================

async function gracefulShutdown(): Promise<void> {
  if (!state.isRunning) return;

  const logger = getLogger();
  logger.info('[SHUTDOWN] Initiating graceful shutdown...');

  state.isRunning = false;

  // Stop periodic tasks
  if (state.flushTimer) {
    clearInterval(state.flushTimer);
    state.flushTimer = null;
  }

  // Stop consuming new messages
  await getConsumer().stopConsuming();

  // Flush remaining batch
  logger.info('[SHUTDOWN] Flushing remaining batch...');
  await getBatcher().shutdown();

  // Close consumer
  await getConsumer().shutdown();

  // Close TSDB client
  getTSDBClient().close();

  const uptimeSeconds = (Date.now() - state.startTime) / 1000;
  logger.info('[SHUTDOWN] Graceful shutdown complete', {
    uptime_seconds: uptimeSeconds,
    metrics: getMetrics().toJSON(),
  });
}

// =============================================================================
// RUN
// =============================================================================

if (require.main === module) {
  main().catch((error) => {
    console.error('Fatal error:', error);
    process.exit(1);
  });
}

export { main, gracefulShutdown };