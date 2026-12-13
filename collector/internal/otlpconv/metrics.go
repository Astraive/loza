package otlpconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
)

// ConvertExportMetricsRequest converts an OTLP ExportMetricsServiceRequest
// into canonical Loza v1 event JSON payloads (one event per metric data point).
func ConvertExportMetricsRequest(req *collectormetricsv1.ExportMetricsServiceRequest, cfg Config) ([][]byte, error) {
	if req == nil {
		return nil, nil
	}
	return convertResourceMetrics(req.ResourceMetrics, cfg)
}

func convertResourceMetrics(resourceMetrics []*metricsv1.ResourceMetrics, cfg Config) ([][]byte, error) {
	out := make([][]byte, 0)
	idOccurrences := make(map[string]int)
	schemaVersion := fallbackString(cfg.SchemaVersion, "v1")
	eventVersion := fallbackString(cfg.EventVersion, "v1")

	appendMetricEvent := func(
		resource *resourcev1.Resource,
		resourceSchemaURL string,
		scope *commonv1.InstrumentationScope,
		scopeSchemaURL string,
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

		baseID, err := eventIDFromMetricDataPoint(
			timeNano, startNano, metric.GetName(), attrs,
			resource, resourceSchemaURL, scope, scopeSchemaURL,
		)
		if err != nil {
			return fmt.Errorf("encode OTLP metric identity: %w", err)
		}
		occurrence := idOccurrences[baseID]
		idOccurrences[baseID] = occurrence + 1
		eventID := baseID
		if occurrence > 0 {
			eventID = fmt.Sprintf("%s_%d", baseID, occurrence)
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
		resourceAttrs := kvToMap(nil, rm.GetResource().GetAttributes())
		service, environment, release := extractResourceContext(resourceAttrs)

		for _, sm := range rm.GetScopeMetrics() {
			scope := sm.GetScope()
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
							rm.GetResource(), rm.GetSchemaUrl(), scope, sm.GetSchemaUrl(),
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
							rm.GetResource(), rm.GetSchemaUrl(), scope, sm.GetSchemaUrl(),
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
							rm.GetResource(), rm.GetSchemaUrl(), scope, sm.GetSchemaUrl(),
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
							rm.GetResource(), rm.GetSchemaUrl(), scope, sm.GetSchemaUrl(),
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
							rm.GetResource(), rm.GetSchemaUrl(), scope, sm.GetSchemaUrl(),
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

func eventIDFromMetricDataPoint(
	timeNano, startNano uint64,
	metricName string,
	attrs map[string]any,
	resource *resourcev1.Resource,
	resourceSchemaURL string,
	scope *commonv1.InstrumentationScope,
	schemaURL string,
) (string, error) {
	fingerprint := struct {
		TimeUnixNano                   uint64         `json:"t"`
		StartTimeUnixNano              uint64         `json:"s"`
		MetricName                     string         `json:"mn"`
		Attributes                     map[string]any `json:"a"`
		ResourceAttributes             map[string]any `json:"ra"`
		ResourceDroppedAttributesCount uint32         `json:"rd"`
		ScopeName                      string         `json:"sn"`
		ScopeVersion                   string         `json:"sv"`
		ScopeAttributes                map[string]any `json:"sa"`
		ScopeDroppedAttributesCount    uint32         `json:"sd"`
		ResourceSchemaURL              string         `json:"ru"`
		SchemaURL                      string         `json:"su"`
	}{
		TimeUnixNano:                   timeNano,
		StartTimeUnixNano:              startNano,
		MetricName:                     metricName,
		Attributes:                     attrs,
		ResourceAttributes:             kvToMap(nil, resource.GetAttributes()),
		ResourceDroppedAttributesCount: resource.GetDroppedAttributesCount(),
		ScopeName:                      scope.GetName(),
		ScopeVersion:                   scope.GetVersion(),
		ScopeAttributes:                kvToMap(nil, scope.GetAttributes()),
		ScopeDroppedAttributesCount:    scope.GetDroppedAttributesCount(),
		ResourceSchemaURL:              resourceSchemaURL,
		SchemaURL:                      schemaURL,
	}
	raw, err := json.Marshal(fingerprint)
	if err != nil {
		return "", fmt.Errorf("marshal OTLP metric identity: %w", err)
	}
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("otlp_metric_%d_%s", timeNano, hex.EncodeToString(sum[:16])), nil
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
