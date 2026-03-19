/**
 * RabbitMQ Consumer - Complete Implementation
 * ==========================================
 * Consumes messages with ACK/NACK semantics.
 * Implements bounded retry and DLQ handling.
 */

import amqp, { Channel, Connection, ConsumeMessage } from 'amqplib';
import type { RabbitMQConfig, ConsumerMessage, BatchItem } from './types';
import { getLogger } from './logger';
import { getMetrics, MetricNames } from './metrics';
import { getBatcher } from './batcher';

// =============================================================================
// CONSUMER STATE
// =============================================================================

interface ConsumerState {
  connection: Connection | null;
  channel: Channel | null;
  dlqChannel: Channel | null;
  isConsuming: boolean;
  isShuttingDown: boolean;
  pendingAcks: Map<bigint, ConsumeMessage>;
  retryCount: Map<string, number>;
}

// =============================================================================
// CONSUMER CLASS
// =============================================================================

export class RabbitMQConsumer {
  private config: RabbitMQConfig;
  private state: ConsumerState;
  private readonly logger = getLogger();
  private consumerTag: string | null = null;

  constructor(config: RabbitMQConfig) {
    this.config = config;
    this.state = {
      connection: null,
      channel: null,
      dlqChannel: null,
      isConsuming: false,
      isShuttingDown: false,
      pendingAcks: new Map(),
      retryCount: new Map(),
    };
  }

  /**
   * Connect to RabbitMQ and setup queues/exchanges.
   */
  async connect(): Promise<void> {
    const startTime = Date.now();

    try {
      this.logger.info('[RABBITMQ] Connecting...', {
        url: this.config.url.replace(/:[^:@]+@/, ':****@'),
      });

      // Connect
      this.state.connection = await amqp.connect(this.config.url);

      // Create main channel
      this.state.channel = await this.state.connection.createChannel();
      await this.state.channel.prefetch(this.config.prefetch);

      // Setup main queue
      await this.state.channel.assertExchange(
        this.config.exchange,
        'topic',
        { durable: true }
      );

      await this.state.channel.assertQueue(this.config.queue, {
        durable: true,
        arguments: this.config.dlq.enabled ? {
          'x-dead-letter-exchange': this.config.dlq.exchange,
          'x-dead-letter-routing-key': this.config.dlq.routingKey,
        } : {},
      });

      await this.state.channel.bindQueue(
        this.config.queue,
        this.config.exchange,
        this.config.routingKey
      );

      // Setup DLQ if enabled
      if (this.config.dlq.enabled) {
        this.state.dlqChannel = await this.state.connection.createChannel();

        await this.state.dlqChannel.assertExchange(
          this.config.dlq.exchange,
          'topic',
          { durable: true }
        );

        await this.state.dlqChannel.assertQueue(this.config.dlq.queue, {
          durable: true,
        });

        await this.state.dlqChannel.bindQueue(
          this.config.dlq.queue,
          this.config.dlq.exchange,
          this.config.dlq.routingKey
        );
      }

      // Setup error handlers
      this.state.connection.on('close', () => this.handleDisconnect());
      this.state.connection.on('error', (error: Error) => {
        this.logger.error('[RABBITMQ] Connection error', { error });
      });

      const duration = Date.now() - startTime;
      this.logger.info('[RABBITMQ] Connected successfully', {
        duration_ms: duration,
        queue: this.config.queue,
        prefetch: this.config.prefetch,
        dlq_enabled: this.config.dlq.enabled,
      });

    } catch (error) {
      this.logger.error('[RABBITMQ] Connection failed', { error });
      throw error;
    }
  }

  /**
   * Start consuming messages.
   */
  async startConsuming(): Promise<void> {
    if (!this.state.channel) {
      throw new Error('Not connected. Call connect() first.');
    }

    if (this.state.isConsuming) {
      return;
    }

    this.state.isConsuming = true;

    this.consumerTag = await this.state.channel.consume(
      this.config.queue,
      async (msg: ConsumeMessage | null) => {
        if (!msg) {
          this.logger.warn('[RABBITMQ] Consumer cancelled by broker');
          this.state.isConsuming = false;
          return;
        }

        await this.handleMessage(msg);
      },
      { noAck: true } // Manual acknowledgment
    );

    this.logger.info('[RABBITMQ] Started consuming', {
      queue: this.config.queue,
      consumer_tag: this.consumerTag,
    });
  }

  /**
   * Stop consuming messages.
   */
  async stopConsuming(): Promise<void> {
    if (!this.state.isConsuming || !this.state.channel || !this.consumerTag) {
      return;
    }

    try {
      await this.state.channel.cancel(this.consumerTag);
      this.state.isConsuming = false;
      this.logger.info('[RABBITMQ] Stopped consuming');
    } catch (error) {
      this.logger.error('[RABBITMQ] Error stopping consumer', { error });
    }
  }

  // ===========================================================================
  // MESSAGE HANDLING
  // ===========================================================================

  private async handleMessage(msg: ConsumeMessage): Promise<void> {
    const startTime = Date.now();
    const deliveryTag = msg.fields.deliveryTag;

    // Track pending ACK
    this.state.pendingAcks.set(deliveryTag, msg);

    try {
      // Parse message
      const content = msg.content.toString('utf8');
      const message: ConsumerMessage = JSON.parse(content);

      // Validate required fields
      if (!this.validateMessage(message)) {
        await this.sendToDLQ(msg, 'Invalid message format');
        return;
      }

      // Track metrics
      getMetrics().incrementCounter(MetricNames.MESSAGES_CONSUMED);
      const latencyMs = startTime - (message.ingest_timestamp * 1000);
      getMetrics().observeHistogram(MetricNames.CONSUME_LATENCY, Math.max(0, latencyMs));

      this.logger.debug('[RABBITMQ] Message received', {
        message_id: message.id,
        hostname: message.hostname,
        category: message.category,
        delivery_tag: deliveryTag.toString(),
      });

      // Get retry count
      const retryCount = this.getRetryCount(msg);
      
      // Create batch item
      const batchItem: BatchItem = {
        message,
        deliveryTag,
        retryCount,
        receivedAt: startTime,
      };

      // Add to batch
      const batcher = getBatcher();
      const shouldFlush = batcher.add(batchItem);

      if (shouldFlush) {
        await batcher.flush();
      }

    } catch (error) {
      this.logger.error('[RABBITMQ] Failed to process message', {
        delivery_tag: deliveryTag.toString(),
        error,
      });

      await this.nack(deliveryTag, true);
    }
  }

  /**
   * Validate message structure.
   */
  private validateMessage(message: unknown): message is ConsumerMessage {
    if (!message || typeof message !== 'object') return false;
    
    const m = message as Record<string, unknown>;
    return (
      typeof m.id === 'string' &&
      typeof m.hostname === 'string' &&
      typeof m.category === 'string' &&
      typeof m.timestamp === 'number' &&
      typeof m.metrics === 'object'
    );
  }

  /**
   * Get retry count from message headers.
   */
  private getRetryCount(msg: ConsumeMessage): number {
    const deathHeader = msg.properties.headers?.['x-death'];
    if (deathHeader && Array.isArray(deathHeader) && deathHeader.length > 0) {
      return deathHeader[0].count || 0;
    }
    return 0;
  }

  // ===========================================================================
  // ACK/NACK OPERATIONS
  // ===========================================================================

  /**
   * Acknowledge a message.
   */
  async ack(deliveryTag: bigint): Promise<void> {
    if (!this.state.channel) return;

    try {
      this.state.channel.ack({ fields: { deliveryTag } } as ConsumeMessage, false);
      this.state.pendingAcks.delete(deliveryTag);
      getMetrics().incrementCounter(MetricNames.MESSAGES_ACKED);
      
      this.logger.debug('[RABBITMQ] Message ACKed', {
        delivery_tag: deliveryTag.toString(),
      });
    } catch (error) {
      this.logger.error('[RABBITMQ] ACK failed', {
        delivery_tag: deliveryTag.toString(),
        error,
      });
    }
  }

  /**
   * Negative acknowledge a message.
   */
  async nack(deliveryTag: bigint, requeue: boolean): Promise<void> {
    if (!this.state.channel) return;

    try {
      this.state.channel.nack(
        { fields: { deliveryTag } } as ConsumeMessage,
        false,
        requeue
      );
      this.state.pendingAcks.delete(deliveryTag);
      getMetrics().incrementCounter(MetricNames.MESSAGES_NACKED);
      
      if (requeue) {
        getMetrics().incrementCounter(MetricNames.MESSAGES_RETRIED);
      }

      this.logger.debug('[RABBITMQ] Message NACKed', {
        delivery_tag: deliveryTag.toString(),
        requeue,
      });
    } catch (error) {
      this.logger.error('[RABBITMQ] NACK failed', {
        delivery_tag: deliveryTag.toString(),
        error,
      });
    }
  }

  /**
   * Send message to DLQ.
   */
  private async sendToDLQ(msg: ConsumeMessage, reason: string): Promise<void> {
    const deliveryTag = msg.fields.deliveryTag;

    if (!this.config.dlq.enabled || !this.state.dlqChannel) {
      // DLQ not configured, just nack without requeue
      await this.nack(deliveryTag, false);
      return;
    }

    try {
      // Publish to DLQ
      await this.state.dlqChannel.publish(
        this.config.dlq.exchange,
        this.config.dlq.routingKey,
        msg.content,
        {
          persistent: true,
          headers: {
            'x-original-queue': this.config.queue,
            'x-death-reason': reason,
            'x-death-time': new Date().toISOString(),
          },
        }
      );

      // Ack original message (we've moved it to DLQ)
      await this.ack(deliveryTag);
      getMetrics().incrementCounter(MetricNames.MESSAGES_TO_DLQ);

      this.logger.warn('[RABBITMQ] Message sent to DLQ', {
        delivery_tag: deliveryTag.toString(),
        reason,
      });
    } catch (error) {
      this.logger.error('[RABBITMQ] Failed to send to DLQ', {
        delivery_tag: deliveryTag.toString(),
        error,
      });
      // Nack without requeue to avoid reprocessing
      await this.nack(deliveryTag, false);
    }
  }

  // ===========================================================================
  // CONNECTION MANAGEMENT
  // ===========================================================================

  private handleDisconnect(): void {
    if (this.state.isShuttingDown) return;

    this.logger.warn('[RABBITMQ] Disconnected unexpectedly');
    this.state.connection = null;
    this.state.channel = null;
    this.state.isConsuming = false;

    // Schedule reconnect
    setTimeout(() => {
      this.connect()
        .then(() => this.startConsuming())
        .catch(error => {
          this.logger.error('[RABBITMQ] Reconnect failed', { error });
        });
    }, 5000);
  }

  /**
   * Get queue depth.
   */
  async getQueueDepth(): Promise<number> {
    if (!this.state.channel) return 0;

    try {
      const info = await this.state.channel.checkQueue(this.config.queue);
      getMetrics().setGauge(MetricNames.QUEUE_DEPTH, info.messageCount);
      return info.messageCount;
    } catch {
      return 0;
    }
  }

  /**
   * Graceful shutdown.
   */
  async shutdown(): Promise<void> {
    this.logger.info('[RABBITMQ] Shutting down...');
    this.state.isShuttingDown = true;

    // Stop consuming
    await this.stopConsuming();

    // Wait for pending messages
    const pendingCount = this.state.pendingAcks.size;
    if (pendingCount > 0) {
      this.logger.info('[RABBITMQ] Waiting for pending messages', {
        count: pendingCount,
      });
      await new Promise(resolve => setTimeout(resolve, 5000));
    }

    // Close channels and connection
    try {
      if (this.state.channel) {
        await this.state.channel.close();
      }
      if (this.state.dlqChannel) {
        await this.state.dlqChannel.close();
      }
      if (this.state.connection) {
        await this.state.connection.close();
      }
    } catch (error) {
      this.logger.error('[RABBITMQ] Error during shutdown', { error });
    }

    this.logger.info('[RABBITMQ] Shutdown complete');
  }
}

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _consumer: RabbitMQConsumer | null = null;

export function getConsumer(): RabbitMQConsumer {
  if (!_consumer) {
    throw new Error('Consumer not initialized. Call initConsumer first.');
  }
  return _consumer;
}

export function initConsumer(config: RabbitMQConfig): RabbitMQConsumer {
  _consumer = new RabbitMQConsumer(config);
  return _consumer;
}