/**
 * Circuit Breaker
 * ===============
 * Protects the TSDB from cascading failures.
 * States: CLOSED → OPEN → HALF_OPEN → CLOSED
 */

import type { CircuitBreakerConfig, CircuitBreakerState, CircuitState } from './types';
import { getLogger } from './logger';
import { getMetrics, recordCircuitBreakerState } from './metrics';
import { CircuitBreakerOpenError } from './types';

// =============================================================================
// CIRCUIT BREAKER CLASS
// =============================================================================

export class CircuitBreaker {
  private config: CircuitBreakerConfig;
  private state: CircuitBreakerState;
  private halfOpenCalls: number = 0;
  private readonly logger = getLogger();

  constructor(config: CircuitBreakerConfig) {
    this.config = config;
    this.state = {
      state: 'CLOSED',
      failureCount: 0,
      successCount: 0,
      lastFailureTime: 0,
      lastStateChange: Date.now(),
      totalCalls: 0,
      totalFailures: 0,
    };
  }

  /**
   * Executes a function with circuit breaker protection.
   * Throws CircuitBreakerOpenError if circuit is OPEN.
   */
  async execute<T>(fn: () => Promise<T>): Promise<T> {
    this.state.totalCalls++;

    // Check if circuit should transition from OPEN to HALF_OPEN
    if (this.state.state === 'OPEN') {
      if (this.shouldTransitionToHalfOpen()) {
        this.transitionTo('HALF_OPEN');
      } else {
        throw new CircuitBreakerOpenError();
      }
    }

    try {
      const result = await fn();
      this.onSuccess();
      return result;
    } catch (error) {
      this.onFailure();
      throw error;
    }
  }

  /**
   * Checks if the circuit can accept a call.
   */
  canExecute(): boolean {
    if (this.state.state === 'CLOSED') {
      return true;
    }
    if (this.state.state === 'HALF_OPEN') {
      return this.halfOpenCalls < this.config.halfOpenMaxCalls;
    }
    // OPEN state
    if (this.shouldTransitionToHalfOpen()) {
      this.transitionTo('HALF_OPEN');
      return true;
    }
    return false;
  }

  /**
   * Gets current state.
   */
  getState(): CircuitState {
    return this.state.state;
  }

  /**
   * Gets detailed state for diagnostics.
   */
  getDetailedState(): CircuitBreakerState {
    return { ...this.state };
  }

  /**
   * Force opens the circuit (for testing/maintenance).
   */
  forceOpen(): void {
    this.transitionTo('OPEN');
  }

  /**
   * Force closes the circuit (for testing/maintenance).
   */
  forceClose(): void {
    this.transitionTo('CLOSED');
  }

  // =========================================================================
  // PRIVATE METHODS
  // =========================================================================

  private onSuccess(): void {
    this.state.failureCount = 0;

    if (this.state.state === 'HALF_OPEN') {
      this.state.successCount++;
      this.halfOpenCalls--;

      if (this.state.successCount >= this.config.successThreshold) {
        this.transitionTo('CLOSED');
      }
    }
  }

  private onFailure(): void {
    this.state.failureCount++;
    this.state.totalFailures++;
    this.state.lastFailureTime = Date.now();

    if (this.state.state === 'HALF_OPEN') {
      this.halfOpenCalls--;
      this.transitionTo('OPEN');
    } else if (this.state.state === 'CLOSED') {
      if (this.state.failureCount >= this.config.failureThreshold) {
        this.transitionTo('OPEN');
      }
    }
  }

  private shouldTransitionToHalfOpen(): boolean {
    const elapsed = Date.now() - this.state.lastFailureTime;
    return elapsed >= this.config.openTimeoutMs;
  }

  private transitionTo(newState: CircuitState): void {
    const previousState = this.state.state;
    this.state.state = newState;
    this.state.lastStateChange = Date.now();

    // Reset counters based on new state
    if (newState === 'CLOSED') {
      this.state.failureCount = 0;
      this.state.successCount = 0;
    } else if (newState === 'HALF_OPEN') {
      this.state.successCount = 0;
      this.halfOpenCalls = 0;
    } else if (newState === 'OPEN') {
      this.state.successCount = 0;
    }

    // Update metrics
    recordCircuitBreakerState(newState);

    // Log state transition
    this.logger.warn(`[CIRCUIT_BREAKER] State transition: ${previousState} → ${newState}`, {
      previous_state: previousState,
      new_state: newState,
      failure_count: this.state.failureCount,
      total_failures: this.state.totalFailures,
      total_calls: this.state.totalCalls,
    });
  }
}

// =============================================================================
// DECORATOR FOR AUTOMATIC CIRCUIT BREAKER
// =============================================================================

export function withCircuitBreaker<T extends (...args: unknown[]) => Promise<unknown>>(
  circuitBreaker: CircuitBreaker,
  fn: T
): T {
  return (async (...args: Parameters<T>) => {
    return circuitBreaker.execute(() => fn(...args));
  }) as T;
}

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _circuitBreaker: CircuitBreaker | null = null;

export function getCircuitBreaker(): CircuitBreaker {
  if (!_circuitBreaker) {
    throw new Error('CircuitBreaker not initialized. Call initCircuitBreaker first.');
  }
  return _circuitBreaker;
}

export function initCircuitBreaker(config: CircuitBreakerConfig): CircuitBreaker {
  _circuitBreaker = new CircuitBreaker(config);
  return _circuitBreaker;
}