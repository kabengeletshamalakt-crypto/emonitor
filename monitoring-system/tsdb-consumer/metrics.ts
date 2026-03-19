/**
 * Metrics Collector
 * =================
 * Internal metrics for observability.
 */

import type { CircuitState } from './types';

// =============================================================================
// METRIC TYPES
// =============================================================================

interface CounterMetric {
  value: number;
  labels: Record<string, string>;
}

interface GaugeMetric {
  value: number;
  labels: Record<string, string>;
}

interface HistogramMetric {
  count: number;
  sum: number;
  min: number;
  max: number;
  buckets: Map<string, number>;
  labels: Record<string, string>;
}

// =============================================================================
// METRICS REGISTRY
// =============================================================================

export class MetricsRegistry {
  private counters: Map<string, CounterMetric> = new Map();
  private gauges: Map<string, GaugeMetric> = new Map();
  private histograms: Map<string, HistogramMetric> = new Map();
  private startTime: number = Date.now();

  // Counters
  incrementCounter(name: string, labels: Record<string, string> = {}): void {
    const key = this.getMetricKey(name, labels);
    const existing = this.counters.get(key);
    if (existing) {
      existing.value += 1;
    } else {
      this.counters.set(key, { value: 1, labels });
    }
  }

  addCounter(name: string, value: number, labels: Record<string, string> = {}): void {
    const key = this.getMetricKey(name, labels);
    const existing = this.counters.get(key);
    if (existing) {
      existing.value += value;
    } else {
      this.counters.set(key, { value, labels });
    }
  }

  // Gauges
  setGauge(name: string, value: number, labels: Record<string, string> = {}): void {
    const key = this.getMetricKey(name, labels);
    this.gauges.set(key, { value, labels });
  }

  // Histograms
  observeHistogram(
    name: string,
    value: number,
    labels: Record<string, string> = {},
    bucketBoundaries: number[] = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]
  ): void {
    const key = this.getMetricKey(name, labels);
    let histogram = this.histograms.get(key);

    if (!histogram) {
      histogram = {
        count: 0,
        sum: 0,
        min: Infinity,
        max: -Infinity,
        buckets: new Map(),
        labels,
      };
      this.histograms.set(key, histogram);
    }

    histogram.count += 1;
    histogram.sum += value;
    histogram.min = Math.min(histogram.min, value);
    histogram.max = Math.max(histogram.max, value);

    for (const boundary of bucketBoundaries) {
      if (value <= boundary) {
        histogram.buckets.set(`le_${boundary}`, (histogram.buckets.get(`le_${boundary}`) || 0) + 1);
      }
    }
    histogram.buckets.set('le_inf', (histogram.buckets.get('le_inf') || 0) + 1);
  }

  // Getters
  getCounterValue(name: string, labels: Record<string, string> = {}): number {
    const key = this.getMetricKey(name, labels);
    return this.counters.get(key)?.value ?? 0;
  }

  getGaugeValue(name: string, labels: Record<string, string> = {}): number {
    const key = this.getMetricKey(name, labels);
    return this.gauges.get(key)?.value ?? 0;
  }

  // Export formats
  toPrometheusFormat(): string {
    const lines: string[] = [];
    const uptimeSeconds = (Date.now() - this.startTime) / 1000;

    lines.push('# HELP process_uptime_seconds Process uptime');
    lines.push('# TYPE process_uptime_seconds gauge');
    lines.push(`process_uptime_seconds ${uptimeSeconds.toFixed(2)}`);
    lines.push('');

    for (const [key, counter] of this.counters) {
      lines.push(`# HELP ${key} Counter metric`);
      lines.push(`# TYPE ${key} counter`);
      lines.push(`${key}${this.formatLabels(counter.labels)} ${counter.value}`);
      lines.push('');
    }

    for (const [key, gauge] of this.gauges) {
      lines.push(`# HELP ${key} Gauge metric`);
      lines.push(`# TYPE ${key} gauge`);
      lines.push(`${key}${this.formatLabels(gauge.labels)} ${gauge.value}`);
      lines.push('');
    }

    for (const [key, histogram] of this.histograms) {
      lines.push(`# HELP ${key} Histogram metric`);
      lines.push(`# TYPE ${key} histogram`);

      for (const [bucketKey, count] of histogram.buckets) {
        const boundary = bucketKey.replace('le_', '');
        const bucketLabels = this.formatLabels({ ...histogram.labels, le: boundary });
        lines.push(`${key}_bucket${bucketLabels} ${count}`);
      }

      const labelsStr = this.formatLabels(histogram.labels);
      lines.push(`${key}_sum${labelsStr} ${histogram.sum}`);
      lines.push(`${key}_count${labelsStr} ${histogram.count}`);
      lines.push('');
    }

    return lines.join('\n');
  }

  toJSON(): object {
    const counters: Record<string, { value: number; labels: Record<string, string> }> = {};
    const gauges: Record<string, { value: number; labels: Record<string, string> }> = {};
    const histograms: Record<string, {
      count: number;
      sum: number;
      min: number;
      max: number;
      avg: number;
      labels: Record<string, string>;
    }> = {};

    for (const [key, counter] of this.counters) {
      counters[key] = { value: counter.value, labels: counter.labels };
    }

    for (const [key, gauge] of this.gauges) {
      gauges[key] = { value: gauge.value, labels: gauge.labels };
    }

    for (const [key, histogram] of this.histograms) {
      histograms[key] = {
        count: histogram.count,
        sum: histogram.sum,
        min: histogram.min === Infinity ? 0 : histogram.min,
        max: histogram.max === -Infinity ? 0 : histogram.max,
        avg: histogram.count > 0 ? histogram.sum / histogram.count : 0,
        labels: histogram.labels,
      };
    }

    return {
      uptime_seconds: (Date.now() - this.startTime) / 1000,
      counters,
      gauges,
      histograms,
    };
  }

  // Helper for computing rates
  getRates(windowMs: number = 60000): {
    consumeRate: number;
    ackRate: number;
    nackRate: number;
    errorRate: number;
  } {
    const windowSeconds = windowMs / 1000;
    return {
      consumeRate: this.getCounterValue('messages_consumed') / windowSeconds,
      ackRate: this.getCounterValue('messages_acked') / windowSeconds,
      nackRate: this.getCounterValue('messages_nacked') / windowSeconds,
      errorRate: this.getCounterValue('errors_total') / windowSeconds,
    };
  }

  reset(): void {
    this.counters.clear();
    this.gauges.clear();
    this.histograms.clear();
    this.startTime = Date.now();
  }

  private getMetricKey(name: string, labels: Record<string, string>): string {
    const sortedLabels = Object.entries(labels)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([k, v]) => `${k}="${v}"`)
      .join(',');
    return sortedLabels ? `${name}{${sortedLabels}}` : name;
  }

  private formatLabels(labels: Record<string, string>): string {
    const entries = Object.entries(labels);
    if (entries.length === 0) return '';
    const sorted = entries.sort(([a], [b]) => a.localeCompare(b));
    return `{${sorted.map(([k, v]) => `${k}="${v}"`).join(',')}}`;
  }
}

// =============================================================================
// PREDEFINED METRIC NAMES
// =============================================================================

export const MetricNames = {
  // Message counters
  MESSAGES_CONSUMED: 'messages_consumed',
  MESSAGES_ACKED: 'messages_acked',
  MESSAGES_NACKED: 'messages_nacked',
  MESSAGES_RETRIED: 'messages_retried',
  MESSAGES_TO_DLQ: 'messages_to_dlq',

  // Batch counters
  BATCHES_PROCESSED: 'batches_processed',
  BATCHES_FAILED: 'batches_failed',
  BATCH_SIZE: 'batch_size',

  // Latency histograms
  CONSUME_LATENCY: 'consume_latency_ms',
  BATCH_LATENCY: 'batch_latency_ms',
  TSDB_LATENCY: 'tsdb_latency_ms',
  PROCESSING_TIME: 'processing_time_ms',

  // Error counters
  ERRORS_TOTAL: 'errors_total',
  TSDB_ERRORS: 'tsdb_errors_total',

  // Gauges
  QUEUE_DEPTH: 'queue_depth',
  WORKERS_ACTIVE: 'workers_active',
  CIRCUIT_BREAKER_STATE: 'circuit_breaker_state',
  BATCH_CURRENT_SIZE: 'batch_current_size',
} as const;

// =============================================================================
// SINGLETON INSTANCE
// =============================================================================

let _registry: MetricsRegistry | null = null;

export function getMetrics(): MetricsRegistry {
  if (!_registry) {
    _registry = new MetricsRegistry();
  }
  return _registry;
}

// =============================================================================
// HELPER FUNCTIONS
// =============================================================================

export function recordCircuitBreakerState(state: CircuitState): void {
  const stateMap: Record<CircuitState, number> = {
    CLOSED: 0,
    OPEN: 1,
    HALF_OPEN: 2,
  };
  getMetrics().setGauge(MetricNames.CIRCUIT_BREAKER_STATE, stateMap[state]);
}

export function recordTSDBCall(
  success: boolean,
  latencyMs: number,
  statusCode: number
): void {
  const metrics = getMetrics();
  
  if (success) {
    metrics.incrementCounter('tsdb_calls_total', { status: statusCode.toString() });
  } else {
    metrics.incrementCounter(MetricNames.TSDB_ERRORS, { status: statusCode.toString() });
    metrics.incrementCounter(MetricNames.ERRORS_TOTAL, { type: 'tsdb' });
  }
  
  metrics.observeHistogram(MetricNames.TSDB_LATENCY, latencyMs);
}