/**
 * Internal Metrics Collector
 * ==========================
 * Collects and exposes internal metrics for observability.
 * Thread-safe, non-blocking operations.
 */

// =============================================================================
// METRIC TYPES
// =============================================================================

interface CounterMetric {
    type: 'counter';
    value: number;
    labels: Record<string, string>;
  }
  
  interface GaugeMetric {
    type: 'gauge';
    value: number;
    labels: Record<string, string>;
  }
  
  interface HistogramMetric {
    type: 'histogram';
    count: number;
    sum: number;
    min: number;
    max: number;
    buckets: Map<string, number>;
    labels: Record<string, string>;
  }
  
  type Metric = CounterMetric | GaugeMetric | HistogramMetric;
  
  // =============================================================================
  // METRICS REGISTRY
  // =============================================================================
  
  class MetricsRegistry {
    private counters: Map<string, CounterMetric> = new Map();
    private gauges: Map<string, GaugeMetric> = new Map();
    private histograms: Map<string, HistogramMetric> = new Map();
    private startTime: number = Date.now();
  
    // Counter operations
    incrementCounter(name: string, labels: Record<string, string> = {}): void {
      const key = this.getMetricKey(name, labels);
      const existing = this.counters.get(key);
      
      if (existing) {
        existing.value += 1;
      } else {
        this.counters.set(key, {
          type: 'counter',
          value: 1,
          labels,
        });
      }
    }
  
    addCounter(name: string, value: number, labels: Record<string, string> = {}): void {
      const key = this.getMetricKey(name, labels);
      const existing = this.counters.get(key);
      
      if (existing) {
        existing.value += value;
      } else {
        this.counters.set(key, {
          type: 'counter',
          value,
          labels,
        });
      }
    }
  
    // Gauge operations
    setGauge(name: string, value: number, labels: Record<string, string> = {}): void {
      const key = this.getMetricKey(name, labels);
      this.gauges.set(key, {
        type: 'gauge',
        value,
        labels,
      });
    }
  
    // Histogram operations (for latency tracking)
    observeHistogram(
      name: string,
      value: number,
      labels: Record<string, string> = {},
      bucketBoundaries: number[] = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000]
    ): void {
      const key = this.getMetricKey(name, labels);
      let histogram = this.histograms.get(key);
      
      if (!histogram) {
        histogram = {
          type: 'histogram',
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
  
      // Update buckets
      for (const boundary of bucketBoundaries) {
        if (value <= boundary) {
          const bucketKey = `le_${boundary}`;
          histogram.buckets.set(bucketKey, (histogram.buckets.get(bucketKey) || 0) + 1);
        }
      }
      // +Inf bucket
      histogram.buckets.set('le_inf', (histogram.buckets.get('le_inf') || 0) + 1);
    }
  
    // Get all metrics
    getCounters(): Map<string, CounterMetric> {
      return new Map(this.counters);
    }
  
    getGauges(): Map<string, GaugeMetric> {
      return new Map(this.gauges);
    }
  
    getHistograms(): Map<string, HistogramMetric> {
      return new Map(this.histograms);
    }
  
    // Get specific metric value
    getCounterValue(name: string, labels: Record<string, string> = {}): number {
      const key = this.getMetricKey(name, labels);
      return this.counters.get(key)?.value ?? 0;
    }
  
    getGaugeValue(name: string, labels: Record<string, string> = {}): number {
      const key = this.getMetricKey(name, labels);
      return this.gauges.get(key)?.value ?? 0;
    }
  
    // Export to Prometheus format
    toPrometheusFormat(): string {
      const lines: string[] = [];
      
      // Add uptime
      lines.push('# HELP process_uptime_seconds Process uptime in seconds');
      lines.push('# TYPE process_uptime_seconds gauge');
      lines.push(`process_uptime_seconds ${(Date.now() - this.startTime) / 1000}`);
      lines.push('');
  
      // Counters
      for (const [key, counter] of this.counters) {
        const labelsStr = this.formatLabels(counter.labels);
        lines.push(`# HELP ${key} Counter metric`);
        lines.push(`# TYPE ${key} counter`);
        lines.push(`${key}${labelsStr} ${counter.value}`);
        lines.push('');
      }
  
      // Gauges
      for (const [key, gauge] of this.gauges) {
        const labelsStr = this.formatLabels(gauge.labels);
        lines.push(`# HELP ${key} Gauge metric`);
        lines.push(`# TYPE ${key} gauge`);
        lines.push(`${key}${labelsStr} ${gauge.value}`);
        lines.push('');
      }
  
      // Histograms
      for (const [key, histogram] of this.histograms) {
        const labelsStr = this.formatLabels(histogram.labels);
        
        lines.push(`# HELP ${key} Histogram metric`);
        lines.push(`# TYPE ${key} histogram`);
        
        // Bucket values
        for (const [bucketKey, count] of histogram.buckets) {
          const boundary = bucketKey.replace('le_', '');
          const bucketLabels = this.formatLabels({ ...histogram.labels, le: boundary });
          lines.push(`${key}_bucket${bucketLabels} ${count}`);
        }
        
        // Sum and count
        lines.push(`${key}_sum${labelsStr} ${histogram.sum}`);
        lines.push(`${key}_count${labelsStr} ${histogram.count}`);
        lines.push('');
      }
  
      return lines.join('\n');
    }
  
    // Export to JSON format
    toJSON(): object {
      const result: Record<string, unknown> = {
        uptime_seconds: (Date.now() - this.startTime) / 1000,
        counters: {},
        gauges: {},
        histograms: {},
      };
  
      for (const [key, counter] of this.counters) {
        (result.counters as Record<string, unknown>)[key] = {
          value: counter.value,
          labels: counter.labels,
        };
      }
  
      for (const [key, gauge] of this.gauges) {
        (result.gauges as Record<string, unknown>)[key] = {
          value: gauge.value,
          labels: gauge.labels,
        };
      }
  
      for (const [key, histogram] of this.histograms) {
        (result.histograms as Record<string, unknown>)[key] = {
          count: histogram.count,
          sum: histogram.sum,
          min: histogram.min === Infinity ? 0 : histogram.min,
          max: histogram.max === -Infinity ? 0 : histogram.max,
          avg: histogram.count > 0 ? histogram.sum / histogram.count : 0,
          labels: histogram.labels,
        };
      }
  
      return result;
    }
  
    // Reset all metrics (for testing)
    reset(): void {
      this.counters.clear();
      this.gauges.clear();
      this.histograms.clear();
      this.startTime = Date.now();
    }
  
    // Private helpers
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
  // PREDEFINED METRIC NAMES
  // =============================================================================
  
  export const MetricNames = {
    // HTTP metrics
    HTTP_REQUESTS_TOTAL: 'http_requests_total',
    HTTP_REJECT_TOTAL: 'http_reject_total',
    HTTP_REQUEST_DURATION: 'http_request_duration_ms',
    
    // Publisher metrics
    PUBLISH_SUCCESS_TOTAL: 'publish_success_total',
    PUBLISH_FAIL_TOTAL: 'publish_fail_total',
    PUBLISH_DURATION: 'publish_duration_ms',
    RETRY_COUNT: 'retry_count',
    
    // Queue metrics
    QUEUE_ESTIMATE: 'queue_estimate',
    QUEUE_DEPTH: 'queue_depth',
    
    // Backpressure metrics
    BACKPRESSURE_WARNING: 'backpressure_warning_total',
    BACKPRESSURE_SLOWDOWN: 'backpressure_slowdown_total',
    BACKPRESSURE_REJECT: 'backpressure_reject_total',
    
    // Connection metrics
    RABBITMQ_CONNECTIONS: 'rabbitmq_connections',
    RABBITMQ_CONNECTION_ERRORS: 'rabbitmq_connection_errors_total',
  } as const;
  
  // Add missing types for backward compatibility
  export const QUEUE_DEPTH = 'queue_depth';
  export const QUEUE_ESTIMATE = 'queue_estimate';
  
  // =============================================================================
  // HELPER FUNCTIONS
  // =============================================================================
  
  /**
   * Records an HTTP request metric.
   */
  export function recordHttpRequest(
    success: boolean,
    statusCode: number,
    durationMs: number
  ): void {
    const metrics = getMetrics();
    
    metrics.incrementCounter(MetricNames.HTTP_REQUESTS_TOTAL, {
      status: statusCode.toString(),
      success: success.toString(),
    });
    
    metrics.observeHistogram(MetricNames.HTTP_REQUEST_DURATION, durationMs, {
      status: statusCode.toString(),
    });
  }
  
  /**
   * Records a publish operation.
   */
  export function recordPublish(
    success: boolean,
    retries: number,
    durationMs: number
  ): void {
    const metrics = getMetrics();
    
    if (success) {
      metrics.incrementCounter(MetricNames.PUBLISH_SUCCESS_TOTAL);
    } else {
      metrics.incrementCounter(MetricNames.PUBLISH_FAIL_TOTAL);
    }
    
    if (retries > 0) {
      metrics.addCounter(MetricNames.RETRY_COUNT, retries);
    }
    
    metrics.observeHistogram(MetricNames.PUBLISH_DURATION, durationMs, {
      success: success.toString(),
    });
  }
  