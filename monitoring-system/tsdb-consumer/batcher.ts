/**
 * Micro-Batcher
 * =============
 * Accumulates messages and flushes by size or time.
 * 
 * Flush triggers:
 * - batch size ≥ N
 * - time elapsed ≥ Δt
 */

import type { BatchConfig, BatchItem, BatchResult, ConsumerMessage, TSDBMetricPayload, TSDBBatchPayload } from './types';
import { getLogger } from './logger';
import { getMetrics, MetricNames } from './metrics';
import { getTSDBClient } from './tsdb-client';

// =============================================================================
// BATCH STATE
// =============================================================================

interface BatchState {
  items: BatchItem[];
  startedAt: number;
  flushTimer: NodeJS.Timeout | null;
}

// =============================================================================
// FLUSH RESULT
// =============================================================================

interface FlushResult {
  success: boolean;
  ackTags: bigint[];
  nackTags: bigint[];
  dlqItems: Array<{ item: BatchItem; error: string }>;
}

// =============================================================================
// BATCHER CLASS
// =============================================================================

export class MicroBatcher {
  private config: BatchConfig;
  private state: BatchState;
  private isFlushing: boolean = false;
  private readonly logger = getLogger();
  
  // Callbacks
  private onAck: (deliveryTag: bigint) => Promise<void>;
  private onNack: (deliveryTag: bigint, requeue: boolean) => Promise<void>;
  private onDLQ: (item: BatchItem, error: string) => Promise<void>;

  constructor(
    config: BatchConfig,
    callbacks: {
      onAck: (deliveryTag: bigint) => Promise<void>;
      onNack: (deliveryTag: bigint, requeue: boolean) => Promise<void>;
      onDLQ: (item: BatchItem, error: string) => Promise<void>;
    }
  ) {
    this.config = config;
    this.onAck = callbacks.onAck;
    this.onNack = callbacks.onNack;
    this.onDLQ = callbacks.onDLQ;
    
    this.state = {
      items: [],
      startedAt: Date.now(),
      flushTimer: null,
    };

    // Start flush timer
    this.scheduleFlush();
  }

  /**
   * Add a message to the current batch.
   * Returns true if batch should be flushed immediately.
   */
  add(item: BatchItem): boolean {
    if (this.isFlushing) {
      // During flush, reject new items
      return false;
    }

    this.state.items.push(item);
    getMetrics().setGauge(MetricNames.BATCH_CURRENT_SIZE, this.state.items.length);

    // Check if batch is full
    if (this.state.items.length >= this.config.maxSize) {
      return true; // Signal to flush
    }

    return false;
  }

  /**
   * Flush current batch.
   */
  async flush(): Promise<BatchResult> {
    if (this.isFlushing) {
      return {
        success: false,
        ackCount: 0,
        nackCount: 0,
        dlqCount: 0,
        errors: [],
        latencyMs: 0,
      };
    }

    if (this.state.items.length === 0) {
      return {
        success: true,
        ackCount: 0,
        nackCount: 0,
        dlqCount: 0,
        errors: [],
        latencyMs: 0,
      };
    }

    this.isFlushing = true;
    const startTime = Date.now();
    const batchItems = [...this.state.items];
    const batchSize = batchItems.length;

    // Clear state
    this.state.items = [];
    this.state.startedAt = Date.now();
    getMetrics().setGauge(MetricNames.BATCH_CURRENT_SIZE, 0);

    // Clear existing timer
    if (this.state.flushTimer) {
      clearTimeout(this.state.flushTimer);
      this.state.flushTimer = null;
    }

    this.logger.info('[BATCH] Starting flush', { batch_size: batchSize });

    try {
      const result = await this.flushToTSDB(batchItems);
      const latencyMs = Date.now() - startTime;

      getMetrics().observeHistogram(MetricNames.BATCH_LATENCY, latencyMs);
      getMetrics().observeHistogram(MetricNames.BATCH_SIZE, batchSize);
      getMetrics().incrementCounter(MetricNames.BATCHES_PROCESSED);

      this.logger.logBatch(batchSize, result.success, latencyMs, {
        ack_count: result.ackCount,
        nack_count: result.nackCount,
        dlq_count: result.dlqCount,
      });

      if (!result.success) {
        getMetrics().incrementCounter(MetricNames.BATCHES_FAILED);
      }

      return {
        success: result.success,
        ackCount: result.ackCount,
        nackCount: result.nackCount,
        dlqCount: result.dlqCount,
        errors: [],
        latencyMs,
      };

    } catch (error) {
      const latencyMs = Date.now() - startTime;
      getMetrics().incrementCounter(MetricNames.BATCHES_FAILED);
      getMetrics().incrementCounter(MetricNames.ERRORS_TOTAL, { type: 'batch' });

      this.logger.error('[BATCH] Flush failed', {
        batch_size: batchSize,
        latency_ms: latencyMs,
        error,
      });

      // Nack all items
      for (const item of batchItems) {
        await this.onNack(item.deliveryTag, true);
      }

      return {
        success: false,
        ackCount: 0,
        nackCount: batchSize,
        dlqCount: 0,
        errors: [{ messageId: 'batch', error: String(error) }],
        latencyMs,
      };

    } finally {
      this.isFlushing = false;
      // Reschedule flush timer
      this.scheduleFlush();
    }
  }

  /**
   * Get current batch size.
   */
  size(): number {
    return this.state.items.length;
  }

  /**
   * Check if batch is empty.
   */
  isEmpty(): boolean {
    return this.state.items.length === 0;
  }

  /**
   * Get time since batch started.
   */
  age(): number {
    return Date.now() - this.state.startedAt;
  }

  /**
   * Shutdown - flush remaining items.
   */
  async shutdown(): Promise<void> {
    // Clear timer
    if (this.state.flushTimer) {
      clearTimeout(this.state.flushTimer);
      this.state.flushTimer = null;
    }

    // Flush remaining items
    while (this.state.items.length > 0) {
      await this.flush();
    }
  }

  // ===========================================================================
  // PRIVATE METHODS
  // ===========================================================================

  private async flushToTSDB(items: BatchItem[]): Promise<FlushResult> {
    const result: FlushResult = {
      success: true,
      ackTags: [],
      nackTags: [],
      dlqItems: [],
    };

    // Build batch payload
    const payload: TSDBBatchPayload = {
      points: items.map(item => this.messageToPayload(item.message)),
    };

    try {
      const client = getTSDBClient();
      const response = await client.ingestBatch(payload);

      // Process response
      if (response.status === 'stored' || response.status === 'partial') {
        // All or partial success - ack successful items
        const inserted = response.inserted ?? items.length;
        const failed = response.failed ?? 0;

        // Assume first N items were inserted (simplified)
        // In production, would need more granular tracking
        for (let i = 0; i < items.length; i++) {
          if (i < inserted) {
            result.ackTags.push(items[i].deliveryTag);
            await this.onAck(items[i].deliveryTag);
            getMetrics().incrementCounter(MetricNames.MESSAGES_ACKED);
          } else {
            // Check retry count
            if (items[i].retryCount >= 3) {
              result.dlqItems.push({
                item: items[i],
                error: response.errors?.[i - inserted] ?? 'Max retries exceeded',
              });
              await this.onDLQ(items[i], 'Max retries exceeded');
              getMetrics().incrementCounter(MetricNames.MESSAGES_TO_DLQ);
            } else {
              result.nackTags.push(items[i].deliveryTag);
              await this.onNack(items[i].deliveryTag, true);
              getMetrics().incrementCounter(MetricNames.MESSAGES_NACKED);
              getMetrics().incrementCounter(MetricNames.MESSAGES_RETRIED);
            }
          }
        }

        result.success = failed === 0;
      } else {
        // Complete failure - nack all
        for (const item of items) {
          if (item.retryCount >= 3) {
            result.dlqItems.push({ item, error: 'Max retries exceeded' });
            await this.onDLQ(item, 'Max retries exceeded');
            getMetrics().incrementCounter(MetricNames.MESSAGES_TO_DLQ);
          } else {
            result.nackTags.push(item.deliveryTag);
            await this.onNack(item.deliveryTag, true);
            getMetrics().incrementCounter(MetricNames.MESSAGES_NACKED);
            getMetrics().incrementCounter(MetricNames.MESSAGES_RETRIED);
          }
        }
        result.success = false;
      }

    } catch (error) {
      // Network or server error - retry all
      result.success = false;
      
      for (const item of items) {
        if (item.retryCount >= 3) {
          result.dlqItems.push({ item, error: String(error) });
          await this.onDLQ(item, String(error));
          getMetrics().incrementCounter(MetricNames.MESSAGES_TO_DLQ);
        } else {
          result.nackTags.push(item.deliveryTag);
          await this.onNack(item.deliveryTag, true);
          getMetrics().incrementCounter(MetricNames.MESSAGES_NACKED);
          getMetrics().incrementCounter(MetricNames.MESSAGES_RETRIED);
        }
      }
    }

    return result;
  }

  private messageToPayload(message: ConsumerMessage): TSDBMetricPayload {
    return {
      hostname: message.hostname,
      category: message.category,
      timestamp: message.timestamp,
      metrics: message.metrics,
      tags: message.tags,
    };
  }

  private scheduleFlush(): void {
    if (this.state.flushTimer) {
      clearTimeout(this.state.flushTimer);
    }

    this.state.flushTimer = setTimeout(() => {
      if (!this.isEmpty()) {
        this.flush().catch(error => {
          this.logger.error('[BATCH] Scheduled flush failed', { error });
        });
      }
    }, this.config.flushIntervalMs);
  }
}

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _batcher: MicroBatcher | null = null;

export function getBatcher(): MicroBatcher {
  if (!_batcher) {
    throw new Error('MicroBatcher not initialized. Call initBatcher first.');
  }
  return _batcher;
}

export function initBatcher(
  config: BatchConfig,
  callbacks: {
    onAck: (deliveryTag: bigint) => Promise<void>;
    onNack: (deliveryTag: bigint, requeue: boolean) => Promise<void>;
    onDLQ: (item: BatchItem, error: string) => Promise<void>;
  }
): MicroBatcher {
  _batcher = new MicroBatcher(config, callbacks);
  return _batcher;
}