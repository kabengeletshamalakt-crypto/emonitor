/**
 * Backpressure Controller
 * =======================
 * Monitors queue depth and applies backpressure to prevent overload.
 * 
 * Levels:
 * - NORMAL: Under warning threshold
 * - WARNING: Above warning threshold (log alert)
 * - SLOWDOWN: Above slowdown threshold (add delay)
 * - REJECT: Above reject threshold (HTTP 429)
 */

import type { ThrottleConfig } from './types';
import { getMetrics, MetricNames } from './metrics';
import { getLogger } from './logger';

// =============================================================================
// BACKPRESSURE LEVELS
// =============================================================================

export enum BackpressureLevel {
  NORMAL = 'NORMAL',
  WARNING = 'WARNING',
  SLOWDOWN = 'SLOWDOWN',
  REJECT = 'REJECT',
}

// =============================================================================
// QUEUE STATE INTERFACE
// =============================================================================

interface QueueState {
  depth: number;
  messageRate: number;  // messages per second
  consumerCount: number;
  lastUpdate: number;
}

// =============================================================================
// BACKPRESSURE CONTROLLER CLASS
// =============================================================================

export class BackpressureController {
  private config: ThrottleConfig;
  private queueState: QueueState;
  private currentLevel: BackpressureLevel = BackpressureLevel.NORMAL;
  private slowDownMultiplier: number = 1;
  private consecutiveRejects: number = 0;

  constructor(config: ThrottleConfig) {
    this.config = config;
    this.queueState = {
      depth: 0,
      messageRate: 0,
      consumerCount: 0,
      lastUpdate: Date.now(),
    };
  }

  /**
   * Updates queue state and determines backpressure level.
   * Should be called periodically with actual queue metrics.
   */
  updateQueueState(
    depth: number,
    messageRate?: number,
    consumerCount?: number
  ): BackpressureLevel {
    const previousLevel = this.currentLevel;
    
    this.queueState = {
      depth,
      messageRate: messageRate ?? this.queueState.messageRate,
      consumerCount: consumerCount ?? this.queueState.consumerCount,
      lastUpdate: Date.now(),
    };

    // Determine level based on thresholds
    if (depth >= this.config.rejectThreshold) {
      this.currentLevel = BackpressureLevel.REJECT;
    } else if (depth >= this.config.slowDownThreshold) {
      this.currentLevel = BackpressureLevel.SLOWDOWN;
    } else if (depth >= this.config.warningThreshold) {
      this.currentLevel = BackpressureLevel.WARNING;
    } else {
      this.currentLevel = BackpressureLevel.NORMAL;
    }

    // Update metrics
    const metrics = getMetrics();
    metrics.setGauge(MetricNames.QUEUE_DEPTH, depth);
    metrics.setGauge(MetricNames.QUEUE_ESTIMATE, depth);

    // Log level transitions
    if (previousLevel !== this.currentLevel) {
      const logger = getLogger();
      logger.warn(`[BACKPRESSURE] Level transition: ${previousLevel} -> ${this.currentLevel}`, {
        queue_depth: depth,
        warning_threshold: this.config.warningThreshold,
        slowdown_threshold: this.config.slowDownThreshold,
        reject_threshold: this.config.rejectThreshold,
      });

      // Update counters
      switch (this.currentLevel) {
        case BackpressureLevel.WARNING:
          metrics.incrementCounter(MetricNames.BACKPRESSURE_WARNING);
          break;
        case BackpressureLevel.SLOWDOWN:
          metrics.incrementCounter(MetricNames.BACKPRESSURE_SLOWDOWN);
          break;
        case BackpressureLevel.REJECT:
          metrics.incrementCounter(MetricNames.BACKPRESSURE_REJECT);
          break;
      }
    }

    return this.currentLevel;
  }

  /**
   * Checks if a request should be allowed, delayed, or rejected.
   * Returns backpressure action for the request.
   */
  check(): {
    level: BackpressureLevel;
    delayMs: number;
    shouldReject: boolean;
  } {
    const result = {
      level: this.currentLevel,
      delayMs: 0,
      shouldReject: false,
    };

    switch (this.currentLevel) {
      case BackpressureLevel.REJECT:
        result.shouldReject = true;
        this.consecutiveRejects++;
        break;

      case BackpressureLevel.SLOWDOWN:
        // Exponential slowdown based on how far above threshold
        const excess = this.queueState.depth - this.config.slowDownThreshold;
        const range = this.config.rejectThreshold - this.config.slowDownThreshold;
        const ratio = Math.min(excess / range, 1.0);
        
        result.delayMs = Math.floor(
          this.config.slowDownDelayMs * Math.pow(this.config.slowDownFactor, ratio * 3)
        );
        
        // Cap at reasonable maximum (1 second)
        result.delayMs = Math.min(result.delayMs, 1000);
        
        this.slowDownMultiplier = ratio + 1;
        break;

      case BackpressureLevel.WARNING:
      case BackpressureLevel.NORMAL:
        this.consecutiveRejects = 0;
        this.slowDownMultiplier = 1;
        break;
    }

    return result;
  }

  /**
   * Gets the current queue depth estimate.
   */
  getQueueDepth(): number {
    return this.queueState.depth;
  }

  /**
   * Gets the current backpressure level.
   */
  getLevel(): BackpressureLevel {
    return this.currentLevel;
  }

  /**
   * Gets detailed backpressure state for diagnostics.
   */
  getState(): {
    level: BackpressureLevel;
    queueDepth: number;
    thresholds: {
      warning: number;
      slowdown: number;
      reject: number;
    };
    slowDownMultiplier: number;
    consecutiveRejects: number;
  } {
    return {
      level: this.currentLevel,
      queueDepth: this.queueState.depth,
      thresholds: {
        warning: this.config.warningThreshold,
        slowdown: this.config.slowDownThreshold,
        reject: this.config.rejectThreshold,
      },
      slowDownMultiplier: this.slowDownMultiplier,
      consecutiveRejects: this.consecutiveRejects,
    };
  }

  /**
   * Simulates queue depth estimation when actual metrics unavailable.
   * Uses publish rate vs consumer capacity heuristic.
   */
  estimateQueueDepth(
    publishedCount: number,
    consumedCount: number,
    previousDepth: number
  ): number {
    const delta = publishedCount - consumedCount;
    return Math.max(0, previousDepth + delta);
  }
}

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _controller: BackpressureController | null = null;

export function getBackpressureController(): BackpressureController {
  if (!_controller) {
    throw new Error('BackpressureController not initialized. Call initBackpressureController first.');
  }
  return _controller;
}

export function initBackpressureController(config: ThrottleConfig): BackpressureController {
  _controller = new BackpressureController(config);
  return _controller;
}

// =============================================================================
// DELAY UTILITY
// =============================================================================

/**
 * Creates a promise that resolves after specified delay.
 * Used for slowdown backpressure.
 */
export function delay(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}