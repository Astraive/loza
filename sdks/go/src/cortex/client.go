package cortex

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
)

const (
	defaultEndpoint   = CortexDefaultEndpoint
	defaultAuthHeader = CortexDefaultAuthHeader
	defaultTimeout    = CortexDefaultTimeoutMS * time.Millisecond
	maxResponseBytes  = CortexMaxResponseBytes
)

// Client is an HTTP client for the Cortex incident intelligence API.
type Client struct {
	endpoint    string
	apiKey      string
	authHeader  string
	httpClient  *http.Client
	endpointErr error
}

// NewClient creates a CortexClient pointing at the given endpoint.
func NewClient(endpoint string) *Client {
	endpoint = strings.TrimRight(strings.TrimSpace(endpoint), "/")
	if endpoint == "" {
		endpoint = defaultEndpoint
	}
	c := &Client{
		endpoint:   endpoint,
		authHeader: defaultAuthHeader,
		httpClient: &http.Client{Timeout: defaultTimeout},
	}
	c.endpointErr = validateEndpoint(c.endpoint, c.apiKey)
	return c
}

// Validate returns any endpoint or security configuration error on the client.
func (c *Client) Validate() error {
	return c.endpointErr
}

// WithAPIKey sets the API key for authentication.
func (c *Client) WithAPIKey(key string) *Client {
	c.apiKey = key
	c.endpointErr = validateEndpoint(c.endpoint, c.apiKey)
	return c
}

// WithAuthHeader overrides the auth header name (default: X-API-Key).
func (c *Client) WithAuthHeader(header string) *Client {
	if strings.TrimSpace(header) != "" {
		c.authHeader = strings.TrimSpace(header)
	}
	return c
}

// WithHTTPClient sets a custom http.Client. A nil client is ignored so the
// default client (and its configured timeout) remains in use, preventing a
// nil-pointer dereference on every request path.
func (c *Client) WithHTTPClient(hc *http.Client) *Client {
	if hc != nil {
		c.httpClient = hc
	}
	return c
}

func isLoopbackHost(hostname string) bool {
	host := strings.ToLower(strings.Trim(hostname, "[]"))
	for _, allowed := range CortexLoopbackHosts {
		if host == allowed {
			return true
		}
	}
	return false
}

func validateEndpoint(endpoint, apiKey string) error {
	u, err := url.Parse(endpoint)
	if err != nil {
		return fmt.Errorf("cortex: invalid endpoint URL: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("cortex: URL must use HTTP(S)")
	}
	if u.User != nil {
		return fmt.Errorf("cortex: credentials must not be embedded in the URL")
	}
	if u.Hostname() == "" {
		return fmt.Errorf("cortex: endpoint must include a host")
	}
	if apiKey != "" && scheme == "http" && !isLoopbackHost(u.Hostname()) {
		return fmt.Errorf("cortex: API keys require HTTPS (HTTP is allowed only for loopback hosts)")
	}
	return nil
}

// Health checks if cortex is healthy.
func (c *Client) Health(ctx context.Context) bool {
	req, err := c.newRequest(ctx, http.MethodGet, CortexHealthPath, nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	raw, err := readResponseBody(resp.Body)
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(raw)) == CortexHealthExpectedBody
}

// Ready checks if cortex is ready to accept requests.
func (c *Client) Ready(ctx context.Context) bool {
	req, err := c.newRequest(ctx, http.MethodGet, CortexReadyPath, nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	var body map[string]any
	if !readBoundedObject(resp.Body, &body) {
		// Fail closed: an undecodable body cannot confirm readiness.
		return false
	}
	s, ok := body["status"].(string)
	return ok && s == CortexReadyExpectedStatus
}

// Metrics fetches Prometheus metrics text from cortex.
func (c *Client) Metrics(ctx context.Context) (string, error) {
	req, err := c.newRequest(ctx, http.MethodGet, CortexMetricsPath, nil)
	if err != nil {
		return "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("cortex: metrics request failed: %w", err)
	}
	defer resp.Body.Close()
	body, err := readResponseBody(resp.Body)
	if err != nil {
		return "", fmt.Errorf("cortex: read metrics response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("cortex: /metrics returned %d: %s", resp.StatusCode, string(body))
	}
	return string(body), nil
}

// Reconstruct reconstructs an incident timeline with root cause analysis.
func (c *Client) Reconstruct(ctx context.Context, incidentID, mode string) (*IncidentContext, error) {
	body := map[string]string{
		"incident_id": incidentID,
		"mode":        mode,
	}
	return c.postIncidentContext(ctx, CortexReconstructPath, body)
}

// ReconstructIncident reconstructs an incident using the URL-path variant.
func (c *Client) ReconstructIncident(ctx context.Context, incidentID, mode string) (*IncidentContext, error) {
	path := "/incidents/" + url.PathEscape(incidentID) + "/reconstruct"
	if strings.TrimSpace(mode) != "" {
		path += "?mode=" + url.QueryEscape(mode)
	}
	return c.postIncidentContext(ctx, path, map[string]string{"mode": mode})
}

// ServiceGraph fetches the dependency graph for a service.
func (c *Client) ServiceGraph(ctx context.Context, service string, depth int) (*GraphView, error) {
	path := "/graph/service/" + url.PathEscape(service) + "?depth=" + strconv.Itoa(depth)
	var result GraphView
	if err := c.getJSON(ctx, path, &result); err != nil {
		return nil, err
	}
	NormalizeGraphNodes(&result)
	if err := ValidateGraphView(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

// IncidentGraph fetches the graph for a specific incident.
func (c *Client) IncidentGraph(ctx context.Context, incidentID string, depth int) (*GraphView, error) {
	path := "/graph/incident/" + url.PathEscape(incidentID) + "?depth=" + strconv.Itoa(depth)
	var result GraphView
	if err := c.getJSON(ctx, path, &result); err != nil {
		return nil, err
	}
	NormalizeGraphNodes(&result)
	if err := ValidateGraphView(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

// RecordRemediation records a remediation action.
func (c *Client) RecordRemediation(ctx context.Context, r *Remediation) error {
	NormalizeRemediation(r)
	if err := ValidateRemediation(r); err != nil {
		return err
	}
	return c.postJSON(ctx, CortexRecordRemediationPath, r, nil)
}

// RecordFeedback records feedback on a remediation outcome.
func (c *Client) RecordFeedback(ctx context.Context, rf *RemediationFeedback) error {
	NormalizeRemediationFeedback(rf)
	if err := ValidateRemediationFeedback(rf); err != nil {
		return err
	}
	return c.postJSON(ctx, CortexRecordFeedbackPath, rf, nil)
}

// SimilarIncidents finds incidents similar to the given one.
// An optional positive limit caps the number of returned incidents.
func (c *Client) SimilarIncidents(ctx context.Context, incidentID string, limit ...int) ([]map[string]any, error) {
	body := map[string]any{
		"incident_id": incidentID,
		"mode":        "fast",
	}
	maxResults := 0
	if len(limit) > 0 && limit[0] > 0 {
		maxResults = limit[0]
		body["limit"] = maxResults
	}
	result, err := c.postIncidentContext(ctx, CortexReconstructPath, body)
	if err != nil {
		return nil, err
	}
	if maxResults > 0 && len(result.SimilarIncidents) > maxResults {
		return result.SimilarIncidents[:maxResults], nil
	}
	return result.SimilarIncidents, nil
}

// IngestBatch sends events directly to cortex.
func (c *Client) IngestBatch(ctx context.Context, events []map[string]any) error {
	body := map[string]any{"events": events}
	return c.postJSON(ctx, CortexIngestBatchPath, body, nil)
}

// --- internal helpers ---

// postIncidentContext POSTs to a reconstruction endpoint and returns the
// decoded IncidentContext after the same normalize/validate sequence. Every
// /reconstruct decode path must use this helper so malformed responses are
// rejected consistently instead of leaking through a single caller.
func (c *Client) postIncidentContext(ctx context.Context, path string, body any) (*IncidentContext, error) {
	var result IncidentContext
	if err := c.postJSON(ctx, path, body, &result); err != nil {
		return nil, err
	}
	NormalizeIncidentContext(&result)
	if err := ValidateIncidentContext(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *Client) newRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	if c.endpointErr != nil {
		return nil, c.endpointErr
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, body)
	if err != nil {
		return nil, err
	}
	if c.apiKey != "" {
		headerVal := c.apiKey
		if strings.EqualFold(c.authHeader, CortexBearerAuthHeader) &&
			!strings.HasPrefix(strings.ToLower(headerVal), strings.ToLower(CortexBearerAuthPrefix)) {
			headerVal = CortexBearerAuthPrefix + headerVal
		}
		req.Header.Set(c.authHeader, headerVal)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

func (c *Client) doJSON(req *http.Request, out any) error {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("cortex: request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := readResponseBody(resp.Body)
	if err != nil {
		return fmt.Errorf("cortex: read response: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("cortex: %s %s returned %d: %s", req.Method, req.URL.Path, resp.StatusCode, string(respBody))
	}

	if out != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("cortex: decode response: %w", err)
		}
	}
	return nil
}

func readResponseBody(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxResponseBytes {
		return raw[:maxResponseBytes], fmt.Errorf("response exceeds %d bytes", maxResponseBytes)
	}
	return raw, nil
}

// readBoundedObject decodes a JSON object from a response body capped at
// maxResponseBytes, so health/readiness probes cannot allocate unbounded
// memory from an oversized or streamed body. It reports false when the body
// exceeds the limit or cannot be decoded as JSON.
func readBoundedObject(body io.Reader, out *map[string]any) bool {
	raw, err := readResponseBody(body)
	if err != nil {
		return false
	}
	return json.NewDecoder(bytes.NewReader(raw)).Decode(out) == nil
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	req, err := c.newRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	return c.doJSON(req, out)
}

func (c *Client) postJSON(ctx context.Context, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("cortex: encode request: %w", err)
		}
		body = bytes.NewReader(data)
	}
	req, err := c.newRequest(ctx, http.MethodPost, path, body)
	if err != nil {
		return err
	}
	return c.doJSON(req, out)
}
