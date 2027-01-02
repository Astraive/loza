package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

const (
	maxCollectorClientResponseBytes = speccontract.MaxCollectorResponseBytes
	defaultCollectorClientTimeout   = 30 * time.Second
)

// CollectorClient communicates with the LOZA collector REST API.
type CollectorClient struct {
	endpoint      string
	collectorName string
	environment   string
	service       string
	apiKey        string
	basicUsername string
	basicPassword string
	initErr       error
	client        *http.Client
}

// CollectorClientConfig configures the collector client.
type CollectorClientConfig struct {
	Endpoint      string
	CollectorName string
	Environment   string
	Service       string
	APIKey        string
	BasicUsername string
	BasicPassword string
	Insecure      bool
	Client        *http.Client
}

// NewCollectorClient creates a new collector client.
func NewCollectorClient(cfg CollectorClientConfig) *CollectorClient {
	endpoint := safeCollectorEndpoint(cfg.Endpoint)
	initErr := validateCollectorCredentials(
		cfg.Endpoint,
		cfg.APIKey,
		cfg.BasicUsername,
		cfg.BasicPassword,
	)
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: defaultCollectorClientTimeout}
	}
	return &CollectorClient{
		endpoint:      strings.TrimRight(endpoint, "/"),
		collectorName: cfg.CollectorName,
		environment:   cfg.Environment,
		service:       cfg.Service,
		apiKey:        cfg.APIKey,
		basicUsername: cfg.BasicUsername,
		basicPassword: cfg.BasicPassword,
		initErr:       initErr,
		client:        cfg.Client,
	}
}

func (c *CollectorClient) collectorPath(route string) string {
	if c.collectorName == "" {
		return route
	}
	return "/collectors/" + url.PathEscape(c.collectorName) + route
}

func (c *CollectorClient) routePath(route speccontract.CollectorRoute, resolvedPath string) string {
	if route.Scope == speccontract.CollectorRouteScopeData {
		return c.collectorPath(resolvedPath)
	}
	return resolvedPath
}

func inferEventService(events []json.RawMessage) string {
	for _, raw := range events {
		var m map[string]any
		if json.Unmarshal(raw, &m) == nil {
			if svc, ok := m["service"].(string); ok && strings.TrimSpace(svc) != "" {
				return strings.TrimSpace(svc)
			}
		}
	}
	return "unknown"
}

func (c *CollectorClient) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	raw, _, err := c.doWithStatus(ctx, method, path, body)
	return raw, err
}

// doWithStatus performs a collector request and also returns the HTTP status
// code. A zero status means no HTTP response was received (e.g. an init or
// transport error).
func (c *CollectorClient) doWithStatus(ctx context.Context, method, path string, body []byte) ([]byte, int, error) {
	if c.initErr != nil {
		return nil, 0, c.initErr
	}
	endpoint := c.endpoint + path
	var req *http.Request
	var err error
	if body != nil {
		req, err = http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	} else {
		req, err = http.NewRequestWithContext(ctx, method, endpoint, nil)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("collector: request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	} else if c.basicUsername != "" {
		req.Header.Set("Authorization", basicAuthorization(c.basicUsername, c.basicPassword))
	}
	if c.environment != "" {
		req.Header.Set("X-Loza-Env", c.environment)
	}
	if c.service != "" {
		req.Header.Set("X-Loza-Service", c.service)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("collector: do: %w", err)
	}
	defer resp.Body.Close()
	raw, err := readCollectorResponse(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("collector: read: %w", err)
	}
	if resp.StatusCode >= 300 {
		return raw, resp.StatusCode, fmt.Errorf("collector: status %d: %s", resp.StatusCode, truncateErrorBody(string(raw)))
	}
	return raw, resp.StatusCode, nil
}

// Validate sends an event to the collector for validation without ingesting it.
func (c *CollectorClient) Validate(ctx context.Context, event json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RouteValidate.Method, c.routePath(speccontract.RouteValidate, speccontract.RouteValidate.Path), event)
}

// Ingest sends events to the collector for ingestion wrapped in the canonical ingest envelope.
func (c *CollectorClient) Ingest(ctx context.Context, events []json.RawMessage) ([]byte, error) {
	service := strings.TrimSpace(c.service)
	if service == "" {
		service = inferEventService(events)
	}
	body, err := speccontract.MarshalIngestEnvelope("loza-go", SDKVersion(), service, events)
	if err != nil {
		return nil, fmt.Errorf("collector: marshal: %w", err)
	}
	return c.do(ctx, speccontract.RouteIngest.Method, c.routePath(speccontract.RouteIngest, speccontract.RouteIngest.Path), body)
}

// Query queries events from the collector.
func (c *CollectorClient) Query(ctx context.Context, query json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RouteQuery.Method, c.routePath(speccontract.RouteQuery, speccontract.RouteQuery.Path), query)
}

// Tail tails events from the collector (server-sent events).
func (c *CollectorClient) Tail(ctx context.Context, filter json.RawMessage) ([]byte, error) {
	path, err := appendFilterQuery(c.routePath(speccontract.RouteTail, speccontract.RouteTail.Path), filter)
	if err != nil {
		return nil, err
	}
	return c.do(ctx, speccontract.RouteTail.Method, path, nil)
}

// Delete deletes events from the collector using path-based routes.
// The filter JSON object must specify one of "event_id" (or "id"), "tenant_id",
// or "user_id". Optional "reason" is forwarded in the JSON body. Bare filter
// objects without a target ID are rejected because the collector rejects bare
// DELETE /events with invalid_path.
func (c *CollectorClient) Delete(ctx context.Context, filter json.RawMessage) ([]byte, error) {
	var fields struct {
		EventID  string `json:"event_id"`
		ID       string `json:"id"`
		TenantID string `json:"tenant_id"`
		UserID   string `json:"user_id"`
		Reason   string `json:"reason"`
	}
	if len(bytes.TrimSpace(filter)) > 0 {
		if err := json.Unmarshal(filter, &fields); err != nil {
			return nil, fmt.Errorf("collector: decode delete filter: %w", err)
		}
	}
	var body []byte
	if strings.TrimSpace(fields.Reason) != "" {
		var err error
		body, err = json.Marshal(map[string]string{"reason": strings.TrimSpace(fields.Reason)})
		if err != nil {
			return nil, fmt.Errorf("collector: marshal delete reason: %w", err)
		}
	}
	if eventID := strings.TrimSpace(fields.EventID); eventID != "" {
		return c.do(ctx, speccontract.RouteDeleteEvent.Method, c.routePath(speccontract.RouteDeleteEvent, "/events/"+url.PathEscape(eventID)), body)
	}
	if id := strings.TrimSpace(fields.ID); id != "" {
		return c.do(ctx, speccontract.RouteDeleteEvent.Method, c.routePath(speccontract.RouteDeleteEvent, "/events/"+url.PathEscape(id)), body)
	}
	if tenantID := strings.TrimSpace(fields.TenantID); tenantID != "" {
		return c.do(ctx, speccontract.RouteDeleteByTenant.Method, c.routePath(speccontract.RouteDeleteByTenant, "/events/by-tenant/"+url.PathEscape(tenantID)), body)
	}
	if userID := strings.TrimSpace(fields.UserID); userID != "" {
		return c.do(ctx, speccontract.RouteDeleteByUser.Method, c.routePath(speccontract.RouteDeleteByUser, "/events/by-user/"+url.PathEscape(userID)), body)
	}
	return nil, fmt.Errorf("collector: delete requires event_id, tenant_id, or user_id")
}

// DeleteEvent deletes a single event by event ID.
func (c *CollectorClient) DeleteEvent(ctx context.Context, eventID string) ([]byte, error) {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return nil, fmt.Errorf("collector: eventID is required")
	}
	return c.do(ctx, speccontract.RouteDeleteEvent.Method, c.routePath(speccontract.RouteDeleteEvent, "/events/"+url.PathEscape(eventID)), nil)
}

// DeleteByTenant deletes events for a tenant ID.
func (c *CollectorClient) DeleteByTenant(ctx context.Context, tenantID string) ([]byte, error) {
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return nil, fmt.Errorf("collector: tenantID is required")
	}
	return c.do(ctx, speccontract.RouteDeleteByTenant.Method, c.routePath(speccontract.RouteDeleteByTenant, "/events/by-tenant/"+url.PathEscape(tenantID)), nil)
}

// DeleteByUser deletes events for a user ID.
func (c *CollectorClient) DeleteByUser(ctx context.Context, userID string) ([]byte, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, fmt.Errorf("collector: userID is required")
	}
	return c.do(ctx, speccontract.RouteDeleteByUser.Method, c.routePath(speccontract.RouteDeleteByUser, "/events/by-user/"+url.PathEscape(userID)), nil)
}

// Replay replays events through the collector.
func (c *CollectorClient) Replay(ctx context.Context, request json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RouteReplay.Method, c.routePath(speccontract.RouteReplay, speccontract.RouteReplay.Path), request)
}

// DLQList lists dead-letter queue entries.
func (c *CollectorClient) DLQList(ctx context.Context, filter json.RawMessage) ([]byte, error) {
	path, err := appendFilterQuery(c.routePath(speccontract.RouteDLQList, speccontract.RouteDLQList.Path), filter)
	if err != nil {
		return nil, err
	}
	return c.do(ctx, speccontract.RouteDLQList.Method, path, nil)
}

func appendFilterQuery(path string, filter json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(filter)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return path, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var fields map[string]any
	if err := dec.Decode(&fields); err != nil {
		return "", fmt.Errorf("collector: encode query filter: %w", err)
	}
	if len(fields) == 0 {
		return path, nil
	}
	values := url.Values{}
	for key, val := range fields {
		if val == nil {
			continue
		}
		switch v := val.(type) {
		case string:
			if v != "" {
				values.Set(key, v)
			}
		case json.Number:
			values.Set(key, v.String())
		case bool:
			values.Set(key, strconv.FormatBool(v))
		case []any:
			for _, item := range v {
				if item == nil {
					continue
				}
				if s, ok := item.(string); ok {
					if s != "" {
						values.Add(key, s)
					}
					continue
				}
				values.Add(key, fmt.Sprint(item))
			}
		default:
			values.Set(key, fmt.Sprint(v))
		}
	}
	encoded := values.Encode()
	if encoded == "" {
		return path, nil
	}
	return path + "?" + encoded, nil
}

// DLQRead reads a dead-letter queue entry by ID.
func (c *CollectorClient) DLQRead(ctx context.Context, id string) ([]byte, error) {
	return c.do(ctx, speccontract.RouteDLQRead.Method, c.routePath(speccontract.RouteDLQRead, "/dlq/"+url.PathEscape(id)), nil)
}

// DLQReplay replays a single dead-letter queue entry by ID.
func (c *CollectorClient) DLQReplay(ctx context.Context, id string) ([]byte, error) {
	return c.do(ctx, speccontract.RouteDLQReplay.Method, c.routePath(speccontract.RouteDLQReplay, "/dlq/"+url.PathEscape(id)+"/replay"), nil)
}

// DLQReplayAll replays all dead-letter queue entries.
func (c *CollectorClient) DLQReplayAll(ctx context.Context) ([]byte, error) {
	return c.do(ctx, speccontract.RouteDLQReplayAll.Method, c.routePath(speccontract.RouteDLQReplayAll, speccontract.RouteDLQReplayAll.Path), nil)
}

// KeysCreate creates a new API key.
func (c *CollectorClient) KeysCreate(ctx context.Context, keyReq json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RouteKeysCreate.Method, c.routePath(speccontract.RouteKeysCreate, speccontract.RouteKeysCreate.Path), keyReq)
}

// KeysRevoke revokes an API key.
func (c *CollectorClient) KeysRevoke(ctx context.Context, keyID string) ([]byte, error) {
	return c.do(ctx, speccontract.RouteKeysRevoke.Method, c.routePath(speccontract.RouteKeysRevoke, "/keys/"+url.PathEscape(keyID)), nil)
}

func (c *CollectorClient) KeysRotate(ctx context.Context, keyID string) ([]byte, error) {
	return c.do(ctx, speccontract.RouteKeysRotate.Method, c.routePath(speccontract.RouteKeysRotate, "/keys/"+url.PathEscape(keyID)+"/rotate"), nil)
}

// SinksList lists configured sinks from the collector.
func (c *CollectorClient) SinksList(ctx context.Context) ([]byte, error) {
	return c.do(ctx, speccontract.RouteSinksList.Method, c.routePath(speccontract.RouteSinksList, speccontract.RouteSinksList.Path), nil)
}

func (c *CollectorClient) SinksTest(ctx context.Context, name string) ([]byte, error) {
	return c.do(ctx, speccontract.RouteSinksTest.Method, c.routePath(speccontract.RouteSinksTest, "/sinks/"+url.PathEscape(name)+"/test"), nil)
}

func readCollectorResponse(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxCollectorClientResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxCollectorClientResponseBytes {
		return raw[:maxCollectorClientResponseBytes], fmt.Errorf("response exceeds %d bytes", maxCollectorClientResponseBytes)
	}
	return raw, nil
}

func (c *CollectorClient) PolicyValidate(ctx context.Context, policy json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RoutePolicyValidate.Method, c.routePath(speccontract.RoutePolicyValidate, speccontract.RoutePolicyValidate.Path), policy)
}

func (c *CollectorClient) SchemaCheck(ctx context.Context, event json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RouteSchemaCheck.Method, c.routePath(speccontract.RouteSchemaCheck, speccontract.RouteSchemaCheck.Path), event)
}

func (c *CollectorClient) SchemaPublish(ctx context.Context, schema json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RouteSchemaPublish.Method, c.routePath(speccontract.RouteSchemaPublish, speccontract.RouteSchemaPublish.Path), schema)
}

func (c *CollectorClient) RetentionApply(ctx context.Context, policy json.RawMessage) ([]byte, error) {
	return c.do(ctx, speccontract.RouteRetentionApply.Method, c.routePath(speccontract.RouteRetentionApply, speccontract.RouteRetentionApply.Path), policy)
}

// Health checks the collector health endpoint.
func (c *CollectorClient) Health(ctx context.Context) error {
	_, err := c.do(ctx, speccontract.RouteHealth.Method, c.routePath(speccontract.RouteHealth, speccontract.RouteHealth.Path), nil)
	return err
}

// Ready checks the collector readiness endpoint.
func (c *CollectorClient) Ready(ctx context.Context) error {
	_, err := c.do(ctx, speccontract.RouteReady.Method, c.routePath(speccontract.RouteReady, speccontract.RouteReady.Path), nil)
	return err
}

// Version returns the collector version metadata.
func (c *CollectorClient) Version(ctx context.Context) ([]byte, error) {
	return c.do(ctx, speccontract.RouteVersion.Method, c.routePath(speccontract.RouteVersion, speccontract.RouteVersion.Path), nil)
}

// Status returns the collector operational status.
func (c *CollectorClient) Status(ctx context.Context) ([]byte, error) {
	return c.do(ctx, speccontract.RouteStatus.Method, c.routePath(speccontract.RouteStatus, speccontract.RouteStatus.Path), nil)
}
