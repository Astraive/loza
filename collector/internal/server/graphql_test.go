package server

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/graphql-go/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testGraphQLSchema(t *testing.T) graphql.Schema {
	t.Helper()
	query := graphql.NewObject(graphql.ObjectConfig{
		Name: "Query",
		Fields: graphql.Fields{
			"health": &graphql.Field{
				Type: graphql.Boolean,
				Resolve: func(p graphql.ResolveParams) (interface{}, error) {
					return true, nil
				},
			},
		},
	})
	schema, err := graphql.NewSchema(graphql.SchemaConfig{Query: query})
	require.NoError(t, err)
	return schema
}

func doGraphQLRequest(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func assertGraphQLErrorCode(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	require.Equal(t, status, rec.Code)
	var body struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, code, body.Error)
}

// TestGraphQLLimitDefaults verifies that NewGraphQLServer reads DepthLimit and
// BatchLimit from config, falling back to safe defaults for unset/invalid values.
func TestGraphQLLimitDefaults(t *testing.T) {
	tests := []struct {
		name      string
		cfg       GraphQLConfig
		wantDepth int
		wantBatch int
	}{
		{"unset uses defaults", GraphQLConfig{}, defaultGraphQLDepthLimit, defaultGraphQLBatchLimit},
		{"configured values used", GraphQLConfig{DepthLimit: 15, BatchLimit: 25}, 15, 25},
		{"non-positive falls back", GraphQLConfig{DepthLimit: -1, BatchLimit: -5}, defaultGraphQLDepthLimit, defaultGraphQLBatchLimit},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := NewGraphQLServer(tt.cfg, nil)
			assert.Equal(t, tt.wantDepth, srv.depthLimit)
			assert.Equal(t, tt.wantBatch, srv.batchLimit)
		})
	}
}

// TestIsIntrospectionQuery guards the word-boundary scan used before the depth
// check; it must not panic at end-of-string and must respect word boundaries.
func TestIsIntrospectionQuery(t *testing.T) {
	tests := []struct {
		query string
		want  bool
	}{
		{`{ health }`, false},
		{`{ a { b { c } } }`, false},
		{`{ __schema { types { name } } }`, true},
		{`{ __typename }`, true},
		{`{ health__schema }`, false},
		{`{ __schemaExtra }`, false},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			assert.Equal(t, tt.want, isIntrospectionQuery(tt.query))
		})
	}
}

// TestGraphQLConfiguredDepthLimit is a regression test: a query deeper than the
// configured limit is rejected, even though it is below the old hardcoded value
// of 10. This fails against the original implementation that ignored the option.
func TestGraphQLConfiguredDepthLimit(t *testing.T) {
	srv := NewGraphQLServer(GraphQLConfig{DepthLimit: 2}, nil)
	h := srv.newHandler(testGraphQLSchema(t))

	rec := doGraphQLRequest(t, h, `{"query":"{ a { b { c } } }"}`)
	assertGraphQLErrorCode(t, rec, http.StatusBadRequest, "query_exceeds_maximum_depth")

	rec = doGraphQLRequest(t, h, `{"query":"{ health }"}`)
	assert.Equal(t, http.StatusOK, rec.Code)

	// A higher configured limit permits queries above the old hardcoded value.
	srv = NewGraphQLServer(GraphQLConfig{DepthLimit: 5}, nil)
	h = srv.newHandler(testGraphQLSchema(t))
	rec = doGraphQLRequest(t, h, `{"query":"{ a { b { c } } }"}`)
	assert.Equal(t, http.StatusOK, rec.Code)
}

// TestGraphQLConfiguredBatchLimit verifies that the configured BatchLimit caps
// the number of operations in a batched request while single requests keep their
// original object-shaped response.
func TestGraphQLConfiguredBatchLimit(t *testing.T) {
	srv := NewGraphQLServer(GraphQLConfig{DepthLimit: 2, BatchLimit: 2}, nil)
	h := srv.newHandler(testGraphQLSchema(t))

	rec := doGraphQLRequest(t, h, `[{"query":"{ health }"},{"query":"{ health }"},{"query":"{ health }"}]`)
	assertGraphQLErrorCode(t, rec, http.StatusBadRequest, "batch_exceeds_maximum_size")

	rec = doGraphQLRequest(t, h, `[{"query":"{ health }"},{"query":"{ health }"}]`)
	require.Equal(t, http.StatusOK, rec.Code)
	var results []json.RawMessage
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &results))
	assert.Len(t, results, 2)

	rec = doGraphQLRequest(t, h, `{"query":"{ health }"}`)
	require.Equal(t, http.StatusOK, rec.Code)
	var single map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &single))

	t.Run("batched query exceeding depth limit is rejected", func(t *testing.T) {
		rec := doGraphQLRequest(t, h, `[{"query":"{ health }"},{"query":"{ a { b { c } } }"}]`)
		assertGraphQLErrorCode(t, rec, http.StatusBadRequest, "query_exceeds_maximum_depth")
	})

	t.Run("batched query requesting introspection is rejected", func(t *testing.T) {
		rec := doGraphQLRequest(t, h, `[{"query":"{ health }"},{"query":"{ __schema { types { name } } }"}]`)
		assertGraphQLErrorCode(t, rec, http.StatusForbidden, "introspection_disabled")
	})

	t.Run("empty batch returns empty JSON array", func(t *testing.T) {
		rec := doGraphQLRequest(t, h, `[]`)
		require.Equal(t, http.StatusOK, rec.Code)
		var empty []json.RawMessage
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &empty))
		assert.Empty(t, empty)
	})

	t.Run("empty and malformed bodies return 400", func(t *testing.T) {
		for _, body := range []string{"", "   ", "{invalid", "[invalid"} {
			rec := doGraphQLRequest(t, h, body)
			assert.Equal(t, http.StatusBadRequest, rec.Code)
		}
	})
}

func TestGraphQLServerHTTPServerTimeouts(t *testing.T) {
	srv := NewGraphQLServer(GraphQLConfig{Enabled: true, Port: ":9310"}, &mockState{})

	s := srv.newServer(http.NotFoundHandler())

	require.NotNil(t, s)
	assert.Equal(t, ":9310", s.Addr)
	assert.Equal(t, graphQLReadHeaderTimeout, s.ReadHeaderTimeout)
	assert.Equal(t, graphQLReadTimeout, s.ReadTimeout)
	assert.Equal(t, graphQLWriteTimeout, s.WriteTimeout)
	assert.Equal(t, graphQLIdleTimeout, s.IdleTimeout)

	// The defect was that all of these were left at zero (unbounded).
	assert.Greater(t, s.ReadHeaderTimeout, time.Duration(0))
	assert.Greater(t, s.ReadTimeout, time.Duration(0))
	assert.Greater(t, s.WriteTimeout, time.Duration(0))
	assert.Greater(t, s.IdleTimeout, time.Duration(0))
}

func TestGraphQLServerRejectsOversizedBody(t *testing.T) {
	schema, err := graphql.NewSchema(graphql.SchemaConfig{
		Query: graphql.NewObject(graphql.ObjectConfig{
			Name: "Query",
			Fields: graphql.Fields{
				"h": &graphql.Field{
					Type: graphql.Boolean,
					Resolve: func(p graphql.ResolveParams) (interface{}, error) {
						return true, nil
					},
				},
			},
		}),
	})
	require.NoError(t, err)

	srv := NewGraphQLServer(GraphQLConfig{Enabled: true, Port: "127.0.0.1:0"}, &mockState{})
	ts := httptest.NewServer(srv.newHandler(schema))
	defer ts.Close()

	t.Run("oversized body is rejected", func(t *testing.T) {
		body := `{"query":"{h}","padding":"` + strings.Repeat("x", maxGraphQLBodyBytes) + `"}`
		resp, err := http.Post(ts.URL+"/graphql", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	})

	t.Run("oversized batched body is rejected", func(t *testing.T) {
		body := `[{"query":"{h}","padding":"` + strings.Repeat("x", maxGraphQLBodyBytes) + `"}]`
		resp, err := http.Post(ts.URL+"/graphql", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	})

	t.Run("normal body still succeeds", func(t *testing.T) {
		resp, err := http.Post(ts.URL+"/graphql", "application/json", strings.NewReader(`{"query":"{h}"}`))
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	})
}

func TestGraphQLServerStartEnforcesConfiguredLimits(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	srv := NewGraphQLServer(GraphQLConfig{
		Enabled:    true,
		Port:       addr,
		DepthLimit: 2,
		BatchLimit: 2,
	}, &mockState{ready: true, healthy: true})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Start(ctx)
	}()
	defer func() {
		cancel()
		_ = srv.Stop(context.Background())
		if err := <-errCh; err != nil {
			assert.ErrorIs(t, err, http.ErrServerClosed)
		}
	}()

	require.Eventually(t, srv.IsReady, 2*time.Second, 10*time.Millisecond)
	endpoint := "http://" + addr + "/graphql"

	t.Run("valid single query succeeds", func(t *testing.T) {
		resp, err := http.Post(endpoint, "application/json", strings.NewReader(`{"query":"{ health }"}`))
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
	})

	t.Run("configured depth limit is enforced", func(t *testing.T) {
		resp, err := http.Post(endpoint, "application/json", strings.NewReader(`{"query":"{ a { b { c } } }"}`))
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		var body struct {
			Error string `json:"error"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
		assert.Equal(t, "query_exceeds_maximum_depth", body.Error)
	})

	t.Run("configured batch limit is enforced", func(t *testing.T) {
		resp, err := http.Post(endpoint, "application/json", strings.NewReader(`[{"query":"{ health }"},{"query":"{ health }"},{"query":"{ health }"}]`))
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		var body struct {
			Error string `json:"error"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
		assert.Equal(t, "batch_exceeds_maximum_size", body.Error)
	})

	t.Run("valid batch within limit succeeds", func(t *testing.T) {
		resp, err := http.Post(endpoint, "application/json", strings.NewReader(`[{"query":"{ health }"},{"query":"{ ready }"}]`))
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var results []json.RawMessage
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&results))
		assert.Len(t, results, 2)
	})

	t.Run("oversized payload is rejected with 413", func(t *testing.T) {
		payload := `{"query":"{ health }","padding":"` + strings.Repeat("x", maxGraphQLBodyBytes) + `"}`
		resp, err := http.Post(endpoint, "application/json", strings.NewReader(payload))
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	})
}

type graphqlTestKeyStore struct {
	records map[string]*auth.KeyRecord
}

func (s *graphqlTestKeyStore) FindByKeyID(_ context.Context, keyID string) (*auth.KeyRecord, error) {
	return s.records[keyID], nil
}

func mustParseCIDR(t *testing.T, cidr string) *net.IPNet {
	t.Helper()
	_, ipNet, err := net.ParseCIDR(cidr)
	require.NoError(t, err)
	return ipNet
}

func TestGraphQLServerAuthPermissions(t *testing.T) {
	serverSecret := []byte("graphql-test-server-secret")
	store := &graphqlTestKeyStore{
		records: map[string]*auth.KeyRecord{
			"kpub01": {
				ID:             "id_pub",
				KeyID:          "kpub01",
				Kind:           auth.KeyKindPublic,
				Roles:          []auth.Role{auth.RoleIngestPublic},
				SecretHash:     auth.HashSecret("pubsecret", serverSecret),
				AllowedOrigins: []string{"https://app.example.test"},
			},
			"ksrv01": {
				ID:         "id_srv",
				KeyID:      "ksrv01",
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleIngestServer},
				SecretHash: auth.HashSecret("srvsecret", serverSecret),
			},
			"kent01": {
				ID:         "id_ent",
				KeyID:      "kent01",
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleIngestEnterprise},
				SecretHash: auth.HashSecret("entsecret", serverSecret),
			},
			"kro01": {
				ID:         "id_ro",
				KeyID:      "kro01",
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleProjectReadonly},
				SecretHash: auth.HashSecret("rosecret", serverSecret),
			},
			"kop01": {
				ID:         "id_op",
				KeyID:      "kop01",
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleProjectOperator},
				SecretHash: auth.HashSecret("opsecret", serverSecret),
			},
			"kadm01": {
				ID:         "id_adm",
				KeyID:      "kadm01",
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleProjectAdmin},
				SecretHash: auth.HashSecret("admsecret", serverSecret),
			},
		},
	}

	cache := auth.NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	srv := NewGraphQLServer(GraphQLConfig{Enabled: true, Port: "127.0.0.1:0"}, &mockState{}).
		WithAuth(store, cache, serverSecret)
	schema := testGraphQLSchema(t)

	h := srv.newHandler(schema)

	tests := []struct {
		name       string
		authHeader string
		origin     string
		wantStatus int
	}{
		{
			name:       "unauthenticated rejected with 401",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "ingest public key rejected with 403",
			authHeader: "Bearer lz_pub_live_kpub01_pubsecret",
			origin:     "https://app.example.test",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "ingest server key rejected with 403",
			authHeader: "Bearer lz_sec_live_ksrv01_srvsecret",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "ingest enterprise key rejected with 403",
			authHeader: "Bearer lz_sec_live_kent01_entsecret",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "project readonly key permitted with 200",
			authHeader: "Bearer lz_sec_live_kro01_rosecret",
			wantStatus: http.StatusOK,
		},
		{
			name:       "project operator key permitted with 200",
			authHeader: "Bearer lz_sec_live_kop01_opsecret",
			wantStatus: http.StatusOK,
		},
		{
			name:       "project admin key permitted with 200",
			authHeader: "Bearer lz_sec_live_kadm01_admsecret",
			wantStatus: http.StatusOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ health }"}`))
			req.Header.Set("Content-Type", "application/json")
			if tt.authHeader != "" {
				req.Header.Set("Authorization", tt.authHeader)
			}
			if tt.origin != "" {
				req.Header.Set("Origin", tt.origin)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			assert.Equal(t, tt.wantStatus, rec.Code)
		})
	}
}

func TestGraphQLServerTrustedProxies(t *testing.T) {
	serverSecret := []byte("graphql-test-server-secret")
	store := &graphqlTestKeyStore{
		records: map[string]*auth.KeyRecord{
			"kip01": {
				ID:         "id_ip",
				KeyID:      "kip01",
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleProjectReadonly},
				SecretHash: auth.HashSecret("ipsecret", serverSecret),
				AllowedIPs: []string{"203.0.113.10"},
			},
		},
	}

	cache := auth.NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}
	srv := NewGraphQLServer(GraphQLConfig{Enabled: true, Port: "127.0.0.1:0"}, &mockState{}).
		WithAuth(store, cache, serverSecret).
		WithTrustedProxies(trusted)
	schema := testGraphQLSchema(t)

	h := srv.newHandler(schema)

	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		wantStatus int
	}{
		{
			name:       "trusted proxy forwards allowed client IP",
			remoteAddr: "10.0.0.1:1234",
			xff:        "203.0.113.10",
			wantStatus: http.StatusOK,
		},
		{
			name:       "trusted proxy rejects spoofed XFF when rightmost untrusted IP is disallowed",
			remoteAddr: "10.0.0.1:1234",
			xff:        "203.0.113.10, 198.51.100.20",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "untrusted peer cannot spoof allowed IP via XFF",
			remoteAddr: "198.51.100.20:1234",
			xff:        "203.0.113.10",
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ health }"}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer lz_sec_live_kip01_ipsecret")
			req.RemoteAddr = tt.remoteAddr
			req.Header.Set("X-Forwarded-For", tt.xff)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			assert.Equal(t, tt.wantStatus, rec.Code)
		})
	}
}
