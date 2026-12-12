export const DEFAULT_HISTOGRAM_BUCKETS: readonly number[] = [
  0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

export interface HistogramSnapshot {
  buckets: Record<string, number>;
  count: number;
  sum: number;
}

export interface MetricsSnapshot {
  counters: Record<string, number>;
  gauges: Record<string, number>;
  labeledCounters?: Record<string, Record<string, number>>;
  emitDuration?: HistogramSnapshot;
}

export interface MetricsCollectorOptions {
  namespace?: string;
  bufferCapacity?: number;
  histogramBuckets?: readonly number[];
}

// Prometheus metric names must match [a-zA-Z_:][a-zA-Z0-9_:]*. The namespace
// and metric name are interpolated into the exposition format below, so any
// other character (notably a newline or space) is replaced with '_' and a
// leading digit is prefixed with '_'. This keeps emitted names valid and
// prevents caller input from injecting arbitrary exposition lines.
function sanitizeMetricName(input: string): string {
  const sanitized = input.replace(/[^a-zA-Z0-9_:]/g, '_');
  return /^[0-9]/.test(sanitized) ? `_${sanitized}` : sanitized;
}

function escapeLabelValue(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/\n/g, '\\n').replace(/"/g, '\\"');
}

export class MetricsCollector {
  private namespace: string;
  private counters: Record<string, number> = {};
  private gauges: Record<string, number> = {};
  private sdkMetricsActive = false;

  // Standard 9 SDK conformance metrics
  private eventsCreated = 0;
  private eventsFinished = 0;
  private backpressure = 0;
  private bufferSize = 0;
  private bufferCapacity = 0;
  private labeledCounters: Record<string, Record<string, number>> = {
    events_emitted_total: {},
    events_dropped_total: {},
    retry_total: {},
  };
  private histogramBuckets: number[];
  private histogramCounts: number[];
  private histogramCount = 0;
  private histogramSum = 0;

  constructor(options?: MetricsCollectorOptions) {
    this.namespace = options?.namespace ?? 'loza_sdk';
    const rawBuckets = options?.histogramBuckets ?? DEFAULT_HISTOGRAM_BUCKETS;
    this.histogramBuckets = [...new Set(rawBuckets.filter(b => Number.isFinite(b) && b > 0))].sort((a, b) => a - b);
    this.histogramCounts = new Array<number>(this.histogramBuckets.length).fill(0);
    if (options !== undefined) {
      this.sdkMetricsActive = true;
      if (options.bufferCapacity !== undefined) {
        this.bufferCapacity = Math.max(0, options.bufferCapacity);
      }
    }
  }

  inc(name: string, amount = 1): void {
    this.counters[name] = (this.counters[name] ?? 0) + amount;
  }

  incLabeled(name: string, labelValue: string, amount = 1): void {
    this.sdkMetricsActive = true;
    if (!this.labeledCounters[name]) {
      this.labeledCounters[name] = {};
    }
    this.labeledCounters[name]![labelValue] = (this.labeledCounters[name]![labelValue] ?? 0) + amount;
  }

  setGauge(name: string, value: number): void {
    this.gauges[name] = value;
  }

  onEventCreated(): void {
    this.sdkMetricsActive = true;
    this.eventsCreated += 1;
  }

  onEventFinished(): void {
    this.sdkMetricsActive = true;
    this.eventsFinished += 1;
  }

  onEventEmitted(success = true): void {
    this.sdkMetricsActive = true;
    const status = success ? 'success' : 'failure';
    this.labeledCounters.events_emitted_total![status] =
      (this.labeledCounters.events_emitted_total![status] ?? 0) + 1;
  }

  onEventDropped(reason: string): void {
    this.sdkMetricsActive = true;
    this.labeledCounters.events_dropped_total![reason] =
      (this.labeledCounters.events_dropped_total![reason] ?? 0) + 1;
  }

  onRetry(attempt: number): void {
    this.sdkMetricsActive = true;
    const key = String(Math.max(1, Math.floor(attempt)));
    this.labeledCounters.retry_total![key] = (this.labeledCounters.retry_total![key] ?? 0) + 1;
  }

  onBackpressure(): void {
    this.sdkMetricsActive = true;
    this.backpressure += 1;
  }

  observeEmitDuration(seconds: number): void {
    this.sdkMetricsActive = true;
    const value = Number.isFinite(seconds) ? Math.max(0, seconds) : 0;
    this.histogramCount += 1;
    this.histogramSum += value;
    for (let i = 0; i < this.histogramBuckets.length; i++) {
      if (value <= this.histogramBuckets[i]!) {
        this.histogramCounts[i]! += 1;
      }
    }
  }

  setBufferSize(size: number): void {
    this.sdkMetricsActive = true;
    this.bufferSize = Math.max(0, size);
  }

  setBufferCapacity(capacity: number): void {
    this.sdkMetricsActive = true;
    this.bufferCapacity = Math.max(0, capacity);
  }

  snapshot(): MetricsSnapshot {
    if (!this.sdkMetricsActive) {
      return {
        counters: { ...this.counters },
        gauges: { ...this.gauges },
      };
    }
    const buckets: Record<string, number> = {};
    for (let i = 0; i < this.histogramBuckets.length; i++) {
      buckets[String(this.histogramBuckets[i])] = this.histogramCounts[i]!;
    }
    const labeled: Record<string, Record<string, number>> = {};
    for (const [k, v] of Object.entries(this.labeledCounters)) {
      labeled[k] = { ...v };
    }
    return {
      counters: {
        ...this.counters,
        events_created_total: this.eventsCreated,
        events_finished_total: this.eventsFinished,
        backpressure_total: this.backpressure,
      },
      gauges: {
        ...this.gauges,
        buffer_size: this.bufferSize,
        buffer_capacity: this.bufferCapacity,
      },
      labeledCounters: labeled,
      emitDuration: {
        buckets,
        count: this.histogramCount,
        sum: this.histogramSum,
      },
    };
  }

  renderPrometheus(namespace?: string): string {
    const rawNamespace = namespace ?? this.namespace;
    const prefix = sanitizeMetricName(rawNamespace.trim()) || 'loza_sdk';
    const lines: string[] = [];

    if (this.sdkMetricsActive) {
      this.appendCounter(lines, prefix, 'events_created_total', 'Total number of events created via StartEvent', this.eventsCreated);
      this.appendCounter(lines, prefix, 'events_finished_total', 'Total number of events finished via Finish/FinishError', this.eventsFinished);
      this.appendLabeledCounter(lines, prefix, 'events_emitted_total', 'Total number of events emitted to sink', 'status', this.labeledCounters.events_emitted_total ?? {});
      this.appendLabeledCounter(lines, prefix, 'events_dropped_total', 'Total number of events dropped', 'reason', this.labeledCounters.events_dropped_total ?? {});
      this.appendLabeledCounter(lines, prefix, 'retry_total', 'Total number of retry attempts', 'attempt', this.labeledCounters.retry_total ?? {});
      this.appendCounter(lines, prefix, 'backpressure_total', 'Total number of backpressure events', this.backpressure);
      this.appendGauge(lines, prefix, 'buffer_size', 'Current number of events in buffer', this.bufferSize);
      this.appendGauge(lines, prefix, 'buffer_capacity', 'Maximum buffer size', this.bufferCapacity);
      this.appendHistogram(lines, prefix, 'emit_duration_seconds', 'Duration of Emit operations in seconds');
    }

    for (const [name, value] of Object.entries(this.counters)) {
      const metric = `${prefix}_${sanitizeMetricName(name)}`;
      lines.push(`# TYPE ${metric} counter`);
      lines.push(`${metric} ${value}`);
    }
    for (const [name, value] of Object.entries(this.gauges)) {
      const metric = `${prefix}_${sanitizeMetricName(name)}`;
      lines.push(`# TYPE ${metric} gauge`);
      lines.push(`${metric} ${value}`);
    }
    return `${lines.join('\n')}\n`;
  }

  private appendCounter(lines: string[], prefix: string, name: string, help: string, value: number): void {
    const metric = `${prefix}_${name}`;
    lines.push(`# HELP ${metric} ${help}`);
    lines.push(`# TYPE ${metric} counter`);
    lines.push(`${metric} ${value}`);
  }

  private appendLabeledCounter(
    lines: string[],
    prefix: string,
    name: string,
    help: string,
    labelName: string,
    values: Record<string, number>,
  ): void {
    const metric = `${prefix}_${name}`;
    lines.push(`# HELP ${metric} ${help}`);
    lines.push(`# TYPE ${metric} counter`);
    for (const [labelValue, count] of Object.entries(values).sort(([a], [b]) => a.localeCompare(b))) {
      lines.push(`${metric}{${labelName}="${escapeLabelValue(labelValue)}"} ${count}`);
    }
  }

  private appendGauge(lines: string[], prefix: string, name: string, help: string, value: number): void {
    const metric = `${prefix}_${name}`;
    lines.push(`# HELP ${metric} ${help}`);
    lines.push(`# TYPE ${metric} gauge`);
    lines.push(`${metric} ${value}`);
  }

  private appendHistogram(lines: string[], prefix: string, name: string, help: string): void {
    const metric = `${prefix}_${name}`;
    lines.push(`# HELP ${metric} ${help}`);
    lines.push(`# TYPE ${metric} histogram`);
    for (let i = 0; i < this.histogramBuckets.length; i++) {
      lines.push(`${metric}_bucket{le="${this.histogramBuckets[i]}"} ${this.histogramCounts[i]}`);
    }
    lines.push(`${metric}_bucket{le="+Inf"} ${this.histogramCount}`);
    lines.push(`${metric}_sum ${this.histogramSum}`);
    lines.push(`${metric}_count ${this.histogramCount}`);
  }
}

export function RenderPrometheus(metrics: MetricsCollector): string {
  return metrics.renderPrometheus();
}
