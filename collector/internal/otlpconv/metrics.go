package otlpconv

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
)

// CountExportMetricsRequest returns the exact number of events that
// ConvertExportMetricsRequest will emit for req without allocating event slices.
func CountExportMetricsRequest(req *collectormetricsv1.ExportMetricsServiceRequest) int {
	if req == nil {
		return 0
	}
	return countResourceMetrics(req.ResourceMetrics)
}

func countResourceMetrics(resourceMetrics []*metricsv1.ResourceMetrics) int {
	total := 0
	for _, rm := range resourceMetrics {
		for _, sm := range rm.GetScopeMetrics() {
			for _, metric := range sm.GetMetrics() {
				if metric == nil {
					continue
				}
				switch data := metric.GetData().(type) {
				case *metricsv1.Metric_Gauge:
					for _, dp := range data.Gauge.GetDataPoints() {
						if dp != nil {
							total++
						}
					}
				case *metricsv1.Metric_Sum:
					for _, dp := range data.Sum.GetDataPoints() {
						if dp != nil {
							total++
						}
					}
				case *metricsv1.Metric_Histogram:
					for _, dp := range data.Histogram.GetDataPoints() {
						if dp != nil {
							total++
						}
					}
				case *metricsv1.Metric_Summary:
					for _, dp := range data.Summary.GetDataPoints() {
						if dp != nil {
							total++
						}
					}
				case *metricsv1.Metric_ExponentialHistogram:
					for _, dp := range data.ExponentialHistogram.GetDataPoints() {
						if dp != nil {
							total++
						}
					}
				}
			}
		}
	}
	return total
}

// ConvertExportMetricsRequest converts an OTLP ExportMetricsServiceRequest
// into canonical Loza v1 event JSON payloads (one event per metric data point).
func ConvertExportMetricsRequest(req *collectormetricsv1.ExportMetricsServiceRequest, cfg Config) ([][]byte, error) {
	if req == nil {
		return nil, nil
	}
	return convertResourceMetrics(req.ResourceMetrics, cfg)
}

func convertResourceMetrics(resourceMetrics []*metricsv1.ResourceMetrics, cfg Config) ([][]byte, error) {
	total := countResourceMetrics(resourceMetrics)
	out := make([][]byte, 0, total)
	idOccurrences := make(map[string]int, total)
	schemaVersion := fallbackString(cfg.SchemaVersion, "v1")
	eventVersion := fallbackString(cfg.EventVersion, "v1")
	hasher := newCanonicalHasher()
	fragBuf := newCanonicalBuffer(512)

	appendMetricEvent := func(
		scope *commonv1.InstrumentationScope,
		scopeSuffix []byte,
		service, environment, release string,
		metric *metricsv1.Metric,
		dpAttrs []*commonv1.KeyValue,
		resourceAttrs map[string]any,
		timeNano, startNano uint64,
		metricFields map[string]any,
	) error {
		attrs := kvToMap(resourceAttrs, dpAttrs)
		attrs["otlp.signal"] = "metric"
		attrs["metric.name"] = metric.GetName()
		if desc := strings.TrimSpace(metric.GetDescription()); desc != "" {
			attrs["metric.description"] = desc
		}
		if unit := strings.TrimSpace(metric.GetUnit()); unit != "" {
			attrs["metric.unit"] = unit
		}
		if scope != nil {
			if name := strings.TrimSpace(scope.GetName()); name != "" {
				attrs["scope.name"] = name
			}
			if ver := strings.TrimSpace(scope.GetVersion()); ver != "" {
				attrs["scope.version"] = ver
			}
		}
		for k, v := range metricFields {
			attrs[k] = v
		}

		baseID, err := eventIDFromMetricDataPointStreaming(hasher, timeNano, startNano, metric.GetName(), attrs, scopeSuffix)
		if err != nil {
			return fmt.Errorf("encode OTLP metric identity: %w", err)
		}
		occurrence := idOccurrences[baseID]
		idOccurrences[baseID] = occurrence + 1
		eventID := baseID
		if occurrence > 0 {
			eventID = baseID + "_" + strconv.Itoa(occurrence)
		}

		event := map[string]any{
			"schema_version": schemaVersion,
			"event_version":  eventVersion,
			"timestamp":      timestampFromNano(timeNano, startNano),
			"event_id":       eventID,
			"service":        fallbackString(service, cfg.DefaultService, "otlp"),
			"event":          fallbackString(strings.TrimSpace(metric.GetName()), "otlp.metric"),
			"kind":           "event",
			"outcome":        "success",
			"attrs":          attrs,
			"source": map[string]any{
				"sdk": "otlp",
			},
		}
		if startNano > 0 {
			event["started_at"] = timestampFromNano(startNano, 0)
		}
		if timeNano > 0 {
			event["finished_at"] = timestampFromNano(timeNano, 0)
		}
		if release != "" {
			event["release"] = release
		}
		if environment != "" {
			event["deployment"] = map[string]any{"environment": environment}
		}

		raw, err := json.Marshal(event)
		if err != nil {
			return err
		}
		out = append(out, raw)
		return nil
	}

	for _, rm := range resourceMetrics {
		resource := rm.GetResource()
		resourceAttrs := kvToMap(nil, resource.GetAttributes())
		service, environment, release := extractResourceContext(resourceAttrs)
		resourcePrefix, err := encodeResourceFingerprintPrefix(fragBuf, resourceAttrs, resource.GetDroppedAttributesCount())
		if err != nil {
			return nil, fmt.Errorf("encode OTLP resource identity: %w", err)
		}
		resourceSchemaURL := rm.GetSchemaUrl()

		for _, sm := range rm.GetScopeMetrics() {
			scope := sm.GetScope()
			scopeAttrs := kvToMap(nil, scope.GetAttributes())
			scopeSuffix, err := encodeScopeFingerprintSuffix(fragBuf, resourcePrefix, resourceSchemaURL, scope, scopeAttrs, sm.GetSchemaUrl())
			if err != nil {
				return nil, fmt.Errorf("encode OTLP scope identity: %w", err)
			}
			for _, metric := range sm.GetMetrics() {
				if metric == nil {
					continue
				}
				switch data := metric.GetData().(type) {
				case *metricsv1.Metric_Gauge:
					for _, dp := range data.Gauge.GetDataPoints() {
						if dp == nil {
							continue
						}
						fields := map[string]any{
							"metric.type": "gauge",
						}
						if val, ok := numberDataPointValue(dp); ok {
							fields["metric.value"] = val
						}
						if err := appendMetricEvent(
							scope, scopeSuffix,
							service, environment, release, metric,
							dp.GetAttributes(), resourceAttrs,
							dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano(), fields,
						); err != nil {
							return nil, err
						}
					}

				case *metricsv1.Metric_Sum:
					temporality := aggregationTemporalityString(data.Sum.GetAggregationTemporality())
					isMonotonic := data.Sum.GetIsMonotonic()
					for _, dp := range data.Sum.GetDataPoints() {
						if dp == nil {
							continue
						}
						fields := map[string]any{
							"metric.type":                    "sum",
							"metric.is_monotonic":            isMonotonic,
							"metric.aggregation_temporality": temporality,
						}
						if val, ok := numberDataPointValue(dp); ok {
							fields["metric.value"] = val
						}
						if err := appendMetricEvent(
							scope, scopeSuffix,
							service, environment, release, metric,
							dp.GetAttributes(), resourceAttrs,
							dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano(), fields,
						); err != nil {
							return nil, err
						}
					}

				case *metricsv1.Metric_Histogram:
					temporality := aggregationTemporalityString(data.Histogram.GetAggregationTemporality())
					for _, dp := range data.Histogram.GetDataPoints() {
						if dp == nil {
							continue
						}
						fields := map[string]any{
							"metric.type":                    "histogram",
							"metric.aggregation_temporality": temporality,
							"metric.count":                   dp.GetCount(),
						}
						if dp.Sum != nil {
							fields["metric.sum"] = sanitizeJSONFloat(dp.GetSum())
						}
						if dp.Min != nil {
							fields["metric.min"] = sanitizeJSONFloat(dp.GetMin())
						}
						if dp.Max != nil {
							fields["metric.max"] = sanitizeJSONFloat(dp.GetMax())
						}
						if len(dp.GetBucketCounts()) > 0 {
							fields["metric.bucket_counts"] = dp.GetBucketCounts()
						}
						if len(dp.GetExplicitBounds()) > 0 {
							bounds := make([]any, len(dp.GetExplicitBounds()))
							for i, b := range dp.GetExplicitBounds() {
								bounds[i] = sanitizeJSONFloat(b)
							}
							fields["metric.explicit_bounds"] = bounds
						}
						if err := appendMetricEvent(
							scope, scopeSuffix,
							service, environment, release, metric,
							dp.GetAttributes(), resourceAttrs,
							dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano(), fields,
						); err != nil {
							return nil, err
						}
					}

				case *metricsv1.Metric_Summary:
					for _, dp := range data.Summary.GetDataPoints() {
						if dp == nil {
							continue
						}
						fields := map[string]any{
							"metric.type":  "summary",
							"metric.count": dp.GetCount(),
							"metric.sum":   sanitizeJSONFloat(dp.GetSum()),
						}
						if qvs := dp.GetQuantileValues(); len(qvs) > 0 {
							quantiles := make([]map[string]any, 0, len(qvs))
							for _, qv := range qvs {
								if qv == nil {
									continue
								}
								quantiles = append(quantiles, map[string]any{
									"quantile": sanitizeJSONFloat(qv.GetQuantile()),
									"value":    sanitizeJSONFloat(qv.GetValue()),
								})
							}
							fields["metric.quantiles"] = quantiles
						}
						if err := appendMetricEvent(
							scope, scopeSuffix,
							service, environment, release, metric,
							dp.GetAttributes(), resourceAttrs,
							dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano(), fields,
						); err != nil {
							return nil, err
						}
					}

				case *metricsv1.Metric_ExponentialHistogram:
					temporality := aggregationTemporalityString(data.ExponentialHistogram.GetAggregationTemporality())
					for _, dp := range data.ExponentialHistogram.GetDataPoints() {
						if dp == nil {
							continue
						}
						fields := map[string]any{
							"metric.type":                    "exponential_histogram",
							"metric.aggregation_temporality": temporality,
							"metric.count":                   dp.GetCount(),
							"metric.scale":                   dp.GetScale(),
							"metric.zero_count":              dp.GetZeroCount(),
						}
						if dp.Sum != nil {
							fields["metric.sum"] = sanitizeJSONFloat(dp.GetSum())
						}
						if dp.Min != nil {
							fields["metric.min"] = sanitizeJSONFloat(dp.GetMin())
						}
						if dp.Max != nil {
							fields["metric.max"] = sanitizeJSONFloat(dp.GetMax())
						}
						if err := appendMetricEvent(
							scope, scopeSuffix,
							service, environment, release, metric,
							dp.GetAttributes(), resourceAttrs,
							dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano(), fields,
						); err != nil {
							return nil, err
						}
					}
				}
			}
		}
	}
	return out, nil
}

func eventIDFromMetricDataPointStreaming(
	w *canonicalWriter,
	timeNano, startNano uint64,
	metricName string,
	attrs map[string]any,
	scopeSuffix []byte,
) (string, error) {
	w.resetHash()
	w.writeRaw(`{"t":`)
	w.writeUint64(timeNano)
	w.writeRaw(`,"s":`)
	w.writeUint64(startNano)
	w.writeRaw(`,"mn":`)
	w.writeString(metricName)
	w.writeRaw(`,"a":`)
	if err := w.writeMap(attrs); err != nil {
		return "", err
	}
	w.writeRawBytes(scopeSuffix)
	return formatEventID("otlp_metric_", timeNano, w.sum256()), nil
}

func numberDataPointValue(dp *metricsv1.NumberDataPoint) (any, bool) {
	switch v := dp.GetValue().(type) {
	case *metricsv1.NumberDataPoint_AsDouble:
		return sanitizeJSONFloat(v.AsDouble), true
	case *metricsv1.NumberDataPoint_AsInt:
		return v.AsInt, true
	default:
		return nil, false
	}
}

func aggregationTemporalityString(t metricsv1.AggregationTemporality) string {
	switch t {
	case metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA:
		return "delta"
	case metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE:
		return "cumulative"
	default:
		return "unspecified"
	}
}
