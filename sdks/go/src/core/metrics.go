package core

import "time"

// MetricsRecorder records SDK and transport observability metrics.
//
// Implementations such as the Prometheus collector in
// github.com/astraive/loza/sdks/go/src/integrations/prometheus satisfy this
// interface without coupling the core module to third-party metric libraries.
type MetricsRecorder interface {
	OnEventCreated()
	OnEventFinished()
	OnEventEmitted(success bool)
	OnEventDropped(reason string)
	ObserveEmitDuration(duration time.Duration)
	OnRetry(attempt int)
	OnBackpressure()
	SetBufferSize(size int)
}
