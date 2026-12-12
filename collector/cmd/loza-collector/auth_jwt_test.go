package main

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

const (
	testJWTSecret   = "0123456789abcdef0123456789abcdef"
	testJWTIssuer   = "https://issuer.loza.test"
	testJWTAudience = "loza-collector"
	testJWTSubject  = "ingest-service"
)

func signTestJWT(t *testing.T, secret string, claims jwt.Claims) string {
	t.Helper()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.HS256, Key: []byte(secret)}, nil)
	if err != nil {
		t.Fatalf("new signer: %v", err)
	}
	token, err := jwt.Signed(signer).Claims(claims).Serialize()
	if err != nil {
		t.Fatalf("serialize jwt: %v", err)
	}
	return token
}

func jwtAuthorizeState(cfg collectorConfig) *collectorState {
	cfg.authEnabled = true
	cfg.identityMode = "jwt"
	cfg.apiKey = testJWTSecret
	return &collectorState{cfg: cfg}
}

func TestAuthorizeJWTBindsConfiguredClaims(t *testing.T) {
	validClaims := func() jwt.Claims {
		return jwt.Claims{
			Issuer:   testJWTIssuer,
			Audience: jwt.Audience{testJWTAudience},
			Subject:  testJWTSubject,
			Expiry:   jwt.NewNumericDate(time.Now().Add(time.Hour)),
		}
	}

	tests := []struct {
		name          string
		expectedSub   string
		mutate        func(*jwt.Claims)
		wantAuthorize bool
	}{
		{name: "valid issuer audience and subject", expectedSub: testJWTSubject, wantAuthorize: true},
		{name: "subject optional when not configured", wantAuthorize: true},
		{
			name: "wrong issuer",
			mutate: func(c *jwt.Claims) {
				c.Issuer = "https://attacker.test"
			},
		},
		{
			name: "missing issuer",
			mutate: func(c *jwt.Claims) {
				c.Issuer = ""
			},
		},
		{
			name: "wrong audience",
			mutate: func(c *jwt.Claims) {
				c.Audience = jwt.Audience{"some-other-service"}
			},
		},
		{
			name: "missing audience",
			mutate: func(c *jwt.Claims) {
				c.Audience = nil
			},
		},
		{
			name:        "wrong subject",
			expectedSub: testJWTSubject,
			mutate: func(c *jwt.Claims) {
				c.Subject = "attacker"
			},
		},
		{
			name: "expired token",
			mutate: func(c *jwt.Claims) {
				c.Expiry = jwt.NewNumericDate(time.Now().Add(-time.Hour))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			claims := validClaims()
			if tt.mutate != nil {
				tt.mutate(&claims)
			}
			token := signTestJWT(t, testJWTSecret, claims)

			cfg := testCollectorConfig()
			cfg.jwtIssuer = testJWTIssuer
			cfg.jwtAudience = []string{testJWTAudience}
			cfg.jwtSubject = tt.expectedSub
			state := jwtAuthorizeState(cfg)

			req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{}`))
			req.Header.Set("Authorization", "Bearer "+token)
			if got := state.authorizeJWT(req); got != tt.wantAuthorize {
				t.Fatalf("authorizeJWT() = %v, want %v", got, tt.wantAuthorize)
			}
		})
	}
}

func TestAuthorizeJWTRejectsTokensWhenExpectedClaimsUnconfigured(t *testing.T) {
	token := signTestJWT(t, testJWTSecret, jwt.Claims{
		Issuer:   testJWTIssuer,
		Audience: jwt.Audience{testJWTAudience},
		Expiry:   jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})

	tests := []struct {
		name   string
		issuer string
		aud    []string
	}{
		{name: "missing issuer"},
		{name: "missing audience", issuer: testJWTIssuer},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testCollectorConfig()
			cfg.jwtIssuer = tt.issuer
			cfg.jwtAudience = tt.aud
			state := jwtAuthorizeState(cfg)

			req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{}`))
			req.Header.Set("Authorization", "Bearer "+token)
			if state.authorizeJWT(req) {
				t.Fatal("authorizeJWT() accepted a token without configured issuer and audience")
			}
		})
	}
}

func TestParseJWTVerificationKeyFailsClosedOnUnsupportedPEM(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	pkcs1PEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PUBLIC KEY",
		Bytes: x509.MarshalPKCS1PublicKey(&rsaKey.PublicKey),
	}))

	edPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	edDER, err := x509.MarshalPKIXPublicKey(edPub)
	if err != nil {
		t.Fatalf("marshal ed25519 public key: %v", err)
	}
	ed25519PEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "PUBLIC KEY",
		Bytes: edDER,
	}))

	truncatedPEM := "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA0123456789abcdef"

	unsupportedPEMs := []struct {
		name string
		raw  string
	}{
		{name: "PKCS#1 RSA public key", raw: pkcs1PEM},
		{name: "Ed25519 PKIX public key", raw: ed25519PEM},
		{name: "truncated PEM header", raw: truncatedPEM},
	}

	hmacAlgs := []jose.SignatureAlgorithm{jose.HS256, jose.HS384, jose.HS512}
	claims := jwt.Claims{
		Issuer:   testJWTIssuer,
		Audience: jwt.Audience{testJWTAudience},
		Subject:  testJWTSubject,
		Expiry:   jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}

	for _, tc := range unsupportedPEMs {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseJWTVerificationKey(tc.raw); got != nil {
				t.Fatalf("parseJWTVerificationKey(%s) = %T, want nil (fail closed)", tc.name, got)
			}

			cfg := testCollectorConfig()
			cfg.authEnabled = true
			cfg.identityMode = "jwt"
			cfg.apiKey = tc.raw
			cfg.jwtIssuer = testJWTIssuer
			cfg.jwtAudience = []string{testJWTAudience}
			cfg.jwtSubject = testJWTSubject
			state := &collectorState{cfg: cfg}

			for _, alg := range hmacAlgs {
				signer, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: []byte(strings.TrimSpace(tc.raw))}, nil)
				if err != nil {
					t.Fatalf("new %s signer: %v", alg, err)
				}
				token, err := jwt.Signed(signer).Claims(claims).Serialize()
				if err != nil {
					t.Fatalf("serialize %s jwt: %v", alg, err)
				}
				req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{}`))
				req.Header.Set("Authorization", "Bearer "+token)
				if state.authorizeJWT(req) {
					t.Fatalf("authorizeJWT() accepted %s token signed with unsupported PEM text (%s)", alg, tc.name)
				}
			}
		})
	}

	// Valid PKIX RSA and ECDSA public keys must continue to work.
	t.Run("valid PKIX RSA and ECDSA keys succeed", func(t *testing.T) {
		rsaPKIX, err := x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
		if err != nil {
			t.Fatalf("marshal rsa pkix: %v", err)
		}
		rsaPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: rsaPKIX}))
		if _, ok := parseJWTVerificationKey(rsaPEM).(*rsa.PublicKey); !ok {
			t.Fatalf("expected *rsa.PublicKey for valid RSA PKIX PEM")
		}

		ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate ecdsa key: %v", err)
		}
		ecPKIX, err := x509.MarshalPKIXPublicKey(&ecKey.PublicKey)
		if err != nil {
			t.Fatalf("marshal ecdsa pkix: %v", err)
		}
		ecPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: ecPKIX}))
		if _, ok := parseJWTVerificationKey(ecPEM).(*ecdsa.PublicKey); !ok {
			t.Fatalf("expected *ecdsa.PublicKey for valid ECDSA PKIX PEM")
		}
	})
}

// TestAuthorizeJWTConcurrentConfigUpdatesRaceFree verifies that authorizeJWT
// reads jwtIssuer, jwtAudience, and jwtSubject from its single cfg snapshot
// without racing against concurrent setConfig updates.
func TestAuthorizeJWTConcurrentConfigUpdatesRaceFree(t *testing.T) {
	token := signTestJWT(t, testJWTSecret, jwt.Claims{
		Issuer:   testJWTIssuer,
		Audience: jwt.Audience{testJWTAudience},
		Subject:  testJWTSubject,
		Expiry:   jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})

	baseCfg := testCollectorConfig()
	baseCfg.authEnabled = true
	baseCfg.identityMode = "jwt"
	baseCfg.apiKey = testJWTSecret
	baseCfg.jwtIssuer = testJWTIssuer
	baseCfg.jwtAudience = []string{testJWTAudience}
	baseCfg.jwtSubject = testJWTSubject
	state := &collectorState{cfg: baseCfg}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			next := baseCfg
			next.rateLimitBurst = 100 + i
			next.jwtAudience = []string{testJWTAudience}
			state.setConfig(next)
		}
		close(stop)
	}()

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					req := httptest.NewRequest(http.MethodPost, "/events", nil)
					req.Header.Set("Authorization", "Bearer "+token)
					if !state.authorizeJWT(req) {
						t.Errorf("authorizeJWT() unexpectedly rejected valid token during concurrent config update")
						return
					}
				}
			}
		}()
	}

	wg.Wait()
}
