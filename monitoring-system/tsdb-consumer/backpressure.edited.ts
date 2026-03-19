/**
 * Backpressure Controller (Downstream)
 * =====================================
 * Monitors TSDB latency and error rates.
 * Adjusts consumption rate accordingly.
 */

import type { BackpressureConfig, BackpressureState } from './types';
import { getLogger } from './logger';
import { getMetrics, MetricNames } from './metrics';

// =============================================================================
// BACKPRESSURE LEVELS
// =============================================================================

export enum BackpressureLevel {
  NORMAL = 'NORMAL',
  SLOWDOWN = 'SLOWDOWN',
  PAUSED = 'PAUSED',
}

// =============================================================================
// BACKPRESSURE CONTROLLER CLASS
// =============================================================================

export class BackpressureController {
  private config: BackpressureConfig;
  private state: BackpressureState;
  private readonly logger = getLogger();
  private latencyHistory: number[] = [];
  private errorHistory: boolean[] = [];
  private readonly historySize: number = 100;

  constructor(config: BackpressureConfig) {
    this.config = config;
    this.state = {
      level: 'normal',
      currentLatencyMs: 0,
      currentErrorRate: 0,
      currentWorkers: 0,
      maxWorkers: 10,
      consecutiveErrors: 0,
    };
  }

  /**
   * Record a TSDB call result.
   */
  recordCall(latencyMs: number, success: boolean): void {
    // Update latency history
    this.latencyHistory.push(latencyMs);
    if (this.latencyHistory.length > this.historySize) {
      this.latencyHistory.shift();
    }

    // Update error history
    this.errorHistory.push(!success);
    if (this.errorHistory.length > this.historySize) {
      this.errorHistory.shift();
    }

    // Calculate current metrics
    this.state.currentLatencyMs = this.calculateAverageLatency();
    this.state.currentErrorRate = this.calculateErrorRate();

    // Update consecutive errors
    if (!success) {
      this.state.consecutiveErrors++;
    } else {
      this.state.consecutiveErrors = 0;
    }

    // Update level
    this.updateLevel();
  }

  /**
   * Get current backpressure level.
   */
  getLevel(): BackpressureLevel {
    return this.state.level;
  }

  /**
   * Get current state.
   */
  getState(): BackpressureState {
    return { ...this.state };
  }

  /**
   * Check if consumption should pause.
   */
  shouldPause(): boolean {
    return this.state.level === 'paused';
  }

  /**
   * Check if consumption should slow down.
   */
  shouldSlowDown(): boolean {
    return this.state.level === 'slowdown';
  }

  /**
   * Get recommended wait time (ms) for slowdown.
   */
  getSlowdownDelay(): number {
    if (this.state.level !== 'slowdown') {
      return 0;
    }

    // Scale delay based on error rate and latency
    const latencyFactor = Math.min(
      this.state.currentLatencyMs / this.config.highLatencyThresholdMs,
      2.0
    );
    const errorFactor = Math.min(
      this.state.currentErrorRate / this.config.highErrorRateThreshold,
      2.0
    );

    const delay = Math.max(latencyFactor, errorFactor) * 100;
    return Math.min(delay, 1000); // Cap at 1 second
  }

  /**
   * Get recommended worker count.
   */
  getRecommendedWorkers(): number {
    if (this.state.level === 'paused') {
      return 0;
    }

    if (this.state.level === 'slowdown') {
      return Math.max(1, Math.floor(this.state.maxWorkers * this.config.slowDownFactor));
    }

    return this.state.maxWorkers;
  }

  /**
   * Set max workers.
   */
  setMaxWorkers(max: number): void {
    this.state.maxWorkers = max;
  }

  /**
   * Set current workers.
   */
  setCurrentWorkers(current: number): void {
    this.state.currentWorkers = current;
    getMetrics().setGauge(MetricNames.WORKERS_ACTIVE, current);
  }

  // ===========================================================================
  // PRIVATE METHODS
  // ===========================================================================

  private calculateAverageLatency(): number {
    if (this.latencyHistory.length === 0) return 0;
    const sum = this.latencyHistory.reduce((a, b) => a + b, 0);
    return sum / this.latencyHistory.length;
  }

  private calculateErrorRate(): number {
    if (this.errorHistory.length === 0) return 0;
    const errors = this.errorHistory.filter(e => e).length;
    return errors / this.errorHistory.length;
  }

  private updateLevel(): void {
    const previousLevel = this.state.level;

    // Check for pause condition
    if (
      this.state.consecutiveErrors >= this.config.pauseThreshold ||
      this.state.currentLatencyMs > this.config.highLatencyThresholdMs * 3 ||
      this.state.currentErrorRate > this.config.highErrorRateThreshold * 3
    ) {
      this.state.level = 'paused';
    }
    // Check for slowdown condition
    else if (
      this.state.currentLatencyMs > this.config.highLatencyThresholdMs ||
      this.state.currentErrorRate > this.config.highErrorRateThreshold
    ) {
      this.state.level = 'slowdown';
    }
    // Check for resume condition
    else if (
      this.state.consecutiveErrors >= this.config.resumeThreshold &&
      this.state.currentLatencyMs <= this.config.highLatencyThresholdMs * 0.5 &&
      this.state.currentErrorRate <= this.config.highErrorRateThreshold * 0.5
    ) {
      this.state.level = 'normal';
    }

    // Log level changes
    if (previousLevel !== this.state.level) {
      this.logger.warn('[BACKPRESSURE] Level changed', {
        previous_level: previousLevel,
        new_level: this.state.level,
        current_latency_ms: this.state.currentLatencyMs.toFixed(2),
        current_error_rate: this.state.currentErrorRate.toFixed(3),
        consecutive_errors: this.state.consecutiveErrors,
      });

      // Update metrics
      getMetrics().incrementCounter(`backpressure_${this.state.level}_total` as any);
    }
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

export function initBackpressureController(config: BackpressureConfig): BackpressureController {
  _controller = new BackpressureController(config);
  return _controller;
}
