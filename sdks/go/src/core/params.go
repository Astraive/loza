package core

import "time"

// Params holds all inputs for starting a canonical event.
// Canonical fields are first-class struct members; extra business context
// goes in Custom or is added later via Enrich.
type Params struct {
	// ── Identity ────────────────────────────────────────────────────────────
	Event    string
	Name     string
	Kind     string
	Message  string
	Level    Level
	LevelSet bool // Set when LevelDebug is explicitly requested; zero otherwise means omitted.

	// ── Correlation IDs ──────────────────────────────────────────────────────
	RequestID    string
	TraceID      string
	SpanID       string
	ParentID     string
	TraceFlags   string
	TraceState   string
	TraceVersion string
	IncidentID   string

	// ── Service metadata ─────────────────────────────────────────────────────
	Service      string
	Version      string
	Release      string
	Environment  string
	DeploymentID string
	Region       string
	Host         string
	Runtime      string

	// ── Request metadata ─────────────────────────────────────────────────────
	Method     string
	Path       string
	Route      string
	StatusCode int
	DurationMS int64
	Outcome    string

	// ── Canonical subject identifiers ───────────────────────────────────────
	UserID         string
	TenantID       string
	WorkspaceID    string
	OrganizationID string
	SessionID      string

	// ── Timing ───────────────────────────────────────────────────────────────
	StartedAt time.Time

	// ── Custom business context ───────────────────────────────────────────────
	// Custom holds domain-specific attrs that LOZA-Go does not know in advance.
	// These are copied into Event.Attrs during StartEvent.
	Custom []Attr
}

// With returns a copy of p with additional attrs appended to Custom.
// It enables a builder style:
//
//	loza.Params{Event: "checkout.request"}.With(
//	    loza.String("tenant.id", tenantID),
//	)
func (p Params) With(attrs ...Attr) Params {
	// Copy before appending: appending directly to p.Custom reuses its backing
	// array when cap > len, so sibling Params built from one base would write to
	// the same index and corrupt each other despite the value receiver.
	p.Custom = append(append([]Attr(nil), p.Custom...), attrs...)
	return p
}

// WithLevel sets the event severity, including LevelDebug (whose numeric value is zero).
func (p Params) WithLevel(level Level) Params {
	p.Level = level
	p.LevelSet = true
	return p
}
