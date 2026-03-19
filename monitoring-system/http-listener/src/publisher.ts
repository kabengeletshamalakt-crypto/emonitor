/**
 * RabbitMQ Publisher with Confirm Channel
 * =======================================
 * Reliable message publishing with:
 * - Confirm channel for guaranteed delivery
 * - Exponential backoff retry
 * - Timeout handling
 * - No silent failures
 */

import amqp, { Channel, Connection, ConsumeMessage } from 'amqplib';
import type { RabbitMQConfig, EnrichedMetricMessage } from './types';
import { getMetrics, MetricNames, recordPublish } from './metrics';
import { getLogger } from './logger';
import { delay } from './backpressure';

// =============================================================================
// PUBLISHER STATE
// =============================================================================

interface PublisherState {
  connection: Connection | null;
  channel: Channel | null;
  isConnected: boolean;
  isConnecting: boolean;
  pendingConfirms: Map<string, {
    resolve: () => void;
    reject: (error: Error) => void;
    timeout: NodeJS.Timeout;
  }>;
  messageCount: number;
  confirmCount: number;
  errorCount: number;
}

// =============================================================================
// PUBLISHER CLASS
// =============================================================================

export class RabbitMQPublisher {
  private config: RabbitMQConfig;
  private state: PublisherState;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private readonly logger = getLogger();

  constructor(config: RabbitMQConfig) {
    this.config = config;
    this.state = {
      connection: null,
      channel: null,
      isConnected: false,
      isConnecting: false,
      pendingConfirms: new Map(),
      messageCount: 0,
      confirmCount: 0,
      errorCount: 0,
    };
  }

  /**
   * Establishes connection and creates confirm channel.
   */
  async connect(): Promise<void> {
    if (this.state.isConnected || this.state.isConnecting) {
      return;
    }

    this.state.isConnecting = true;
    const startTime = Date.now();

    try {
      // Connect to RabbitMQ
      this.logger.info('[RABBITMQ] Connecting...', {
        url: this.config.url.replace(/:[^:@]+@/, ':****@'),
      });

      this.state.connection = await amqp.connect(this.config.url);
      
      // Create confirm channel
      this.state.channel = await this.state.connection.createConfirmChannel();
      
      // Assert exchange
      await this.state.channel.assertExchange(
        this.config.exchange,
        this.config.exchangeType,
        { durable: true }
      );

      // Setup confirm listener
      this.state.channel.on('ack', (seq: number) => {
        this.handleConfirm(seq, true);
      });

      this.state.channel.on('nack', (seq: number) => {
        this.handleConfirm(seq, false);
      });

      // Setup error handlers
      this.state.connection.on('close', () => {
        this.handleDisconnect();
      });

      this.state.connection.on('error', (error: Error) => {
        this.logger.error('[RABBITMQ] Connection error', { error });
        getMetrics().incrementCounter(MetricNames.RABBITMQ_CONNECTION_ERRORS);
      });

      this.state.channel.on('error', (error: Error) => {
        this.logger.error('[RABBITMQ] Channel error', { error });
      });

      this.state.isConnected = true;
      this.state.isConnecting = false;

      const duration = Date.now() - startTime;
      this.logger.info('[RABBITMQ] Connected successfully', {
        duration_ms: duration,
        exchange: this.config.exchange,
        confirm_mode: this.config.confirmMode,
      });

      getMetrics().setGauge(MetricNames.RABBITMQ_CONNECTIONS, 1);

    } catch (error) {
      this.state.isConnecting = false;
      this.logger.error('[RABBITMQ] Connection failed', { error });
      getMetrics().incrementCounter(MetricNames.RABBITMQ_CONNECTION_ERRORS);
      throw error;
    }
  }

  /**
   * Handles confirm/nack from broker.
   */
  private handleConfirm(seq: number, success: boolean): void {
    const key = seq.toString();
    const pending = this.state.pendingConfirms.get(key);
    
    if (pending) {
      clearTimeout(pending.timeout);
      this.state.pendingConfirms.delete(key);
      
      if (success) {
        this.state.confirmCount++;
        pending.resolve();
      } else {
        pending.reject(new Error('Message nacked by broker'));
      }
    }
  }

  /**
   * Handles unexpected disconnection.
   */
  private handleDisconnect(): void {
    this.logger.warn('[RABBITMQ] Disconnected unexpectedly');
    
    this.state.isConnected = false;
    this.state.connection = null;
    this.state.channel = null;
    
    getMetrics().setGauge(MetricNames.RABBITMQ_CONNECTIONS, 0);
    
    // Reject all pending confirms
    for (const [key, pending] of this.state.pendingConfirms) {
      clearTimeout(pending.timeout);
      pending.reject(new Error('Connection lost'));
      this.state.pendingConfirms.delete(key);
    }
    
    // Schedule reconnect
    this.scheduleReconnect();
  }

  /**
   * Schedules automatic reconnection.
   */
  private scheduleReconnect(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
    }
    
    this.reconnectTimer = setTimeout(async () => {
      try {
        await this.connect();
      } catch (error) {
        this.logger.error('[RABBITMQ] Reconnect failed', { error });
        this.scheduleReconnect();
      }
    }, 5000);
  }

  /**
   * Publishes a message with retry logic.
   * Implements exponential backoff: delay_k = min(base * 2^k, max)
   */
  async publish(
    message: EnrichedMetricMessage,
    routingKey: string
  ): Promise<void> {
    const startTime = Date.now();
    let lastError: Error | null = null;
    let attempts = 0;

    for (let attempt = 0; attempt <= this.config.retryAttempts; attempt++) {
      attempts = attempt;

      // Ensure connection
      if (!this.state.isConnected) {
        try {
          await this.connect();
        } catch (error) {
          lastError = error as Error;
          
          if (attempt < this.config.retryAttempts) {
            const delayMs = this.calculateBackoff(attempt);
            this.logger.warn('[RABBITMQ] Connection failed, retrying...', {
              attempt: attempt + 1,
              delay_ms: delayMs,
              error: lastError.message,
            });
            await delay(delayMs);
            continue;
          }
          break;
        }
      }

      try {
        // Publish with confirm
        await this.publishWithConfirm(message, routingKey);
        
        const duration = Date.now() - startTime;
        recordPublish(true, attempts, duration);
        
        this.state.messageCount++;
        this.logger.logPublish(
          message.id,
          message.hostname,
          message.category,
          true,
          attempts,
          duration
        );
        
        return; // Success

      } catch (error) {
        lastError = error as Error;
        this.state.errorCount++;
        
        if (attempt < this.config.retryAttempts) {
          const delayMs = this.calculateBackoff(attempt);
          this.logger.warn('[RABBITMQ] Publish failed, retrying...', {
            attempt: attempt + 1,
            delay_ms: delayMs,
            message_id: message.id,
            error: lastError.message,
          });
          await delay(delayMs);
        }
      }
    }

    // All retries exhausted
    const duration = Date.now() - startTime;
    recordPublish(false, attempts, duration);
    
    this.logger.logPublish(
      message.id,
      message.hostname,
      message.category,
      false,
      attempts,
      duration,
      lastError ?? new Error('Unknown error')
    );

    throw new Error(
      `Publish failed after ${attempts} attempts: ${lastError?.message ?? 'Unknown error'}`
    );
  }

  /**
   * Publishes message with confirm mode.
   */
  private async publishWithConfirm(
    message: EnrichedMetricMessage,
    routingKey: string
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      if (!this.state.channel) {
        return reject(new Error('Channel not available'));
      }

      const content = Buffer.from(JSON.stringify(message));
      const seq = this.state.channel.publish(
        this.config.exchange,
        routingKey,
        content,
        {
          persistent: true,
          contentType: 'application/json',
          messageId: message.id,
          timestamp: message.ingest_timestamp,
          headers: {
            'x-message-version': message.version,
            'x-source-ip': message.source_ip,
          },
        }
      );

      if (!seq) {
        return reject(new Error('Channel write buffer full'));
      }

      // Setup timeout
      const timeout = setTimeout(() => {
        this.state.pendingConfirms.delete(seq.toString());
        reject(new Error(`Publish timeout after ${this.config.publishTimeoutMs}ms`));
      }, this.config.publishTimeoutMs);

      // Store pending confirm
      this.state.pendingConfirms.set(seq.toString(), {
        resolve,
        reject,
        timeout,
      });
    });
  }

  /**
   * Calculates exponential backoff delay.
   * delay_k = min(base * 2^k, max)
   */
  private calculateBackoff(attempt: number): number {
    const base = this.config.retryBaseMs;
    const max = this.config.retryMaxMs;
    const delay = base * Math.pow(2, attempt);
    return Math.min(delay, max);
  }

  /**
   * Gets queue depth estimate (requires management plugin or queue declaration).
   */
  async getQueueDepth(queueName?: string): Promise<number> {
    if (!this.state.channel) {
      return 0;
    }

    try {
      const queue = queueName ?? this.config.queue;
      const info = await this.state.channel.checkQueue(queue);
      return info.messageCount;
    } catch {
      return 0;
    }
  }

  /**
   * Gets publisher statistics.
   */
  getStats(): {
    isConnected: boolean;
    messageCount: number;
    confirmCount: number;
    errorCount: number;
    pendingCount: number;
  } {
    return {
      isConnected: this.state.isConnected,
      messageCount: this.state.messageCount,
      confirmCount: this.state.confirmCount,
      errorCount: this.state.errorCount,
      pendingCount: this.state.pendingConfirms.size,
    };
  }

  /**
   * Graceful shutdown.
   */
  async close(): Promise<void> {
    this.logger.info('[RABBITMQ] Closing connection...');

    // Clear reconnect timer
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
    }

    // Wait for pending confirms (with timeout)
    const pendingCount = this.state.pendingConfirms.size;
    if (pendingCount > 0) {
      this.logger.info('[RABBITMQ] Waiting for pending confirms...', {
        count: pendingCount,
      });
      
      await new Promise(resolve => setTimeout(resolve, 5000));
    }

    // Close channel and connection
    try {
      if (this.state.channel) {
        await this.state.channel.close();
      }
      if (this.state.connection) {
        await this.state.connection.close();
      }
    } catch (error) {
      this.logger.error('[RABBITMQ] Error during close', { error });
    }

    this.state.isConnected = false;
    this.state.channel = null;
    this.state.connection = null;
    
    getMetrics().setGauge(MetricNames.RABBITMQ_CONNECTIONS, 0);
    
    this.logger.info('[RABBITMQ] Connection closed');
  }
}

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _publisher: RabbitMQPublisher | null = null;

export function getPublisher(): RabbitMQPublisher {
  if (!_publisher) {
    throw new Error('Publisher not initialized. Call initPublisher first.');
  }
  return _publisher;
}

export function initPublisher(config: RabbitMQConfig): RabbitMQPublisher {
  _publisher = new RabbitMQPublisher(config);
  return _publisher;
}