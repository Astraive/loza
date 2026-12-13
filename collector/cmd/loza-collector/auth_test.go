package main

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func mtlsTestRequest(certs ...*x509.Certificate) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "/ingest", nil)
	req.TLS = &tls.ConnectionState{PeerCertificates: certs}
	return req
}

func mtlsTestCert(cn string, dnsNames, emails []string) *x509.Certificate {
	return &x509.Certificate{
		Subject:        pkix.Name{CommonName: cn},
		DNSNames:       dnsNames,
		EmailAddresses: emails,
	}
}

func mtlsTestState(cns, dns, emails []string) *collectorState {
	return &collectorState{cfg: collectorConfig{
		authEnabled:       true,
		identityMode:      "mtls",
		mtlsAllowedCNs:    cns,
		mtlsAllowedDNS:    dns,
		mtlsAllowedEmails: emails,
	}}
}

// TestAuthorizeMTLSFailsClosedWithoutAllowlist reproduces the reported defect:
// with no allowlists configured, a client certificate with a non-empty CN must
// NOT be granted admin authorization. The previous "backward compat" branch
// returned true for any such certificate.
func TestAuthorizeMTLSFailsClosedWithoutAllowlist(t *testing.T) {
	state := mtlsTestState(nil, nil, nil)
	req := mtlsTestRequest(mtlsTestCert("any-client", nil, nil))

	if state.authorizeMTLS(req) {
		t.Fatal("authorizeMTLS granted access to a certificate with a non-empty CN when no allowlist was configured")
	}
	if state.isAuthorized(req) {
		t.Fatal("isAuthorized granted admin access with no mTLS identity allowlist configured")
	}
}

func TestAuthorizeMTLSRejectsNilAndEmptyCNWithoutAllowlist(t *testing.T) {
	state := mtlsTestState(nil, nil, nil)

	cases := []struct {
		name  string
		certs []*x509.Certificate
	}{
		{name: "no peer certificate"},
		{name: "nil certificate", certs: []*x509.Certificate{nil}},
		{name: "empty CN", certs: []*x509.Certificate{mtlsTestCert("", nil, nil)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if state.authorizeMTLS(mtlsTestRequest(tc.certs...)) {
				t.Fatal("authorizeMTLS unexpectedly granted access")
			}
		})
	}
}

func TestAuthorizeMTLSCNAllowlist(t *testing.T) {
	state := mtlsTestState([]string{"trusted-client"}, nil, nil)

	if !state.authorizeMTLS(mtlsTestRequest(mtlsTestCert("trusted-client", nil, nil))) {
		t.Fatal("matching CN should be authorized")
	}
	if state.authorizeMTLS(mtlsTestRequest(mtlsTestCert("untrusted-client", nil, nil))) {
		t.Fatal("non-matching CN must not be authorized")
	}
}

func TestAuthorizeMTLSDNSAndEmailAllowlists(t *testing.T) {
	dnsState := mtlsTestState(nil, []string{"agent.example.test"}, nil)
	if !dnsState.authorizeMTLS(mtlsTestRequest(mtlsTestCert("client", []string{"agent.example.test"}, nil))) {
		t.Fatal("matching DNS name should be authorized")
	}
	if dnsState.authorizeMTLS(mtlsTestRequest(mtlsTestCert("client", []string{"other.example.test"}, nil))) {
		t.Fatal("non-matching DNS name must not be authorized")
	}

	emailState := mtlsTestState(nil, nil, []string{"agent@example.test"})
	if !emailState.authorizeMTLS(mtlsTestRequest(mtlsTestCert("client", nil, []string{"agent@example.test"}))) {
		t.Fatal("matching email should be authorized")
	}
	if emailState.authorizeMTLS(mtlsTestRequest(mtlsTestCert("client", nil, []string{"other@example.test"}))) {
		t.Fatal("non-matching email must not be authorized")
	}
}

func TestValidateFileConfigRejectsMTLSWithoutAllowlist(t *testing.T) {
	cfg := validFileConfig()
	cfg.Identity.Mode = "mtls"
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "mtls_allowed") {
		t.Fatalf("expected mTLS-without-allowlist rejection, got %v", err)
	}

	cfg.Identity.MTLSAllowedCNs = []string{"trusted-client"}
	if err := validateFileConfig(cfg); err != nil {
		t.Fatalf("mTLS with a CN allowlist should be valid: %v", err)
	}
}

// TestAuthorizeMTLSChecksOnlyLeafCertificate verifies that an attacker with an
// unallowed leaf certificate cannot bypass mTLS authorization by appending an
// extra certificate matching the CN, DNS, or email allowlist at PeerCertificates[1].
func TestAuthorizeMTLSChecksOnlyLeafCertificate(t *testing.T) {
	tests := []struct {
		name  string
		state *collectorState
		certs []*x509.Certificate
	}{
		{
			name:  "extra cert matching CN allowlist is ignored",
			state: mtlsTestState([]string{"admin-client"}, nil, nil),
			certs: []*x509.Certificate{
				mtlsTestCert("low-priv-client", nil, nil),
				mtlsTestCert("admin-client", nil, nil),
			},
		},
		{
			name:  "extra cert matching DNS allowlist is ignored",
			state: mtlsTestState(nil, []string{"admin.example.test"}, nil),
			certs: []*x509.Certificate{
				mtlsTestCert("low-priv-client", []string{"user.example.test"}, nil),
				mtlsTestCert("extra", []string{"admin.example.test"}, nil),
			},
		},
		{
			name:  "extra cert matching email allowlist is ignored",
			state: mtlsTestState(nil, nil, []string{"admin@example.test"}),
			certs: []*x509.Certificate{
				mtlsTestCert("low-priv-client", nil, []string{"user@example.test"}),
				mtlsTestCert("extra", nil, []string{"admin@example.test"}),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := mtlsTestRequest(tt.certs...)
			if tt.state.authorizeMTLS(req) {
				t.Fatal("authorizeMTLS() granted access based on non-leaf PeerCertificates[1]")
			}
			rec := httptest.NewRecorder()
			tt.state.handleOTLPLogs(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("HTTP status = %d, want 401 Unauthorized", rec.Code)
			}
		})
	}

	// Valid leaf certificate with an intermediate cert in PeerCertificates[1] must still succeed.
	validState := mtlsTestState([]string{"trusted-client"}, nil, nil)
	validReq := mtlsTestRequest(
		mtlsTestCert("trusted-client", nil, nil),
		mtlsTestCert("intermediate-ca", nil, nil),
	)
	if !validState.authorizeMTLS(validReq) {
		t.Fatal("authorizeMTLS() rejected a valid leaf certificate followed by an intermediate cert")
	}
}
