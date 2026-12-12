package main

import (
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/subtle"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"strings"
	"time"

	collectorauth "github.com/astraive/loza/collector/internal/auth"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

func (s *collectorState) isAuthorized(r *http.Request) bool {
	cfg := s.config()
	if !cfg.authEnabled {
		return true
	}
	if collectorauth.GetAuthContext(r.Context()) != nil {
		return true
	}

	mode := strings.ToLower(strings.TrimSpace(cfg.identityMode))
	switch mode {
	case "", "payload", "api_key":
		return s.authorizeAPIKey(r)
	case "jwt":
		return s.authorizeJWT(r)
	case "mtls":
		return s.authorizeMTLS(r)
	default:
		return s.authorizeAPIKey(r)
	}
}

func (s *collectorState) authorizeAPIKey(r *http.Request) bool {
	cfg := s.config()
	if cfg.apiKey == "" {
		s.logAuthFailure(r, "api_key_unconfigured")
		return false
	}
	providedKey := strings.TrimSpace(r.Header.Get(cfg.apiKeyHeader))
	authorized := subtle.ConstantTimeCompare([]byte(providedKey), []byte(cfg.apiKey)) == 1
	if !authorized {
		s.logAuthFailure(r, "api_key")
	}
	return authorized
}

func (s *collectorState) authorizeJWT(r *http.Request) bool {
	cfg := s.config()
	authorization := strings.TrimSpace(r.Header.Get("Authorization"))
	if authorization == "" {
		s.logAuthFailure(r, "jwt_missing_authorization")
		return false
	}
	if !strings.HasPrefix(strings.ToLower(authorization), "bearer ") {
		s.logAuthFailure(r, "jwt_invalid_authorization_header")
		return false
	}
	token := strings.TrimSpace(authorization[len("Bearer "):])
	if token == "" {
		s.logAuthFailure(r, "jwt_empty_token")
		return false
	}
	key := jwtVerificationKey(strings.TrimSpace(cfg.apiKey))
	if key == nil {
		s.logAuthFailure(r, "jwt_verification_key_unconfigured")
		return false
	}
	if cfg.jwtIssuer == "" || len(cfg.jwtAudience) == 0 {
		s.logAuthFailure(r, "jwt_expected_claims_unconfigured")
		return false
	}

	parsed, err := jwt.ParseSigned(token, jwtSignatureAlgorithms(key))
	if err != nil {
		s.logAuthFailure(r, "jwt_parse_failed")
		return false
	}

	claims := jwt.Claims{}
	if err := parsed.Claims(key, &claims); err != nil {
		s.logAuthFailure(r, "jwt_claims_failed")
		return false
	}
	expected := jwt.Expected{
		Time:        time.Now(),
		Issuer:      cfg.jwtIssuer,
		AnyAudience: jwt.Audience(cfg.jwtAudience),
		Subject:     cfg.jwtSubject,
	}
	if err := claims.Validate(expected); err != nil {
		s.logAuthFailure(r, "jwt_validation_failed")
		return false
	}
	return true
}

func (s *collectorState) authorizeMTLS(r *http.Request) bool {
	cfg := s.config()
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		s.logAuthFailure(r, "mtls_missing_client_certificate")
		return false
	}
	hasCNAllowlist := len(cfg.mtlsAllowedCNs) > 0
	hasDNSAllowlist := len(cfg.mtlsAllowedDNS) > 0
	hasEmailAllowlist := len(cfg.mtlsAllowedEmails) > 0
	// Fail closed: mTLS authorization requires at least one explicit identity
	// allowlist. Trusting any certificate with a non-empty CommonName would
	// turn authentication into full admin authorization for every client the
	// TLS handshake accepts.
	if !hasCNAllowlist && !hasDNSAllowlist && !hasEmailAllowlist {
		s.logAuthFailure(r, "mtls_no_identity_allowlist")
		return false
	}

	// Evaluate identity allowlists against only the verified leaf certificate.
	// Clients can send extra unverified or intermediate certificates in the
	// TLS handshake; inspecting PeerCertificates[1:] would let an attacker
	// append a certificate matching the allowlist and bypass leaf identity checks.
	cert := r.TLS.PeerCertificates[0]
	if cert == nil {
		s.logAuthFailure(r, "mtls_missing_client_certificate")
		return false
	}
	cn := cert.Subject.CommonName
	// Check CN against allowlist
	if hasCNAllowlist && cn != "" {
		for _, allowed := range cfg.mtlsAllowedCNs {
			if cn == allowed {
				return true
			}
		}
	}
	// Check DNS names against allowlist
	if hasDNSAllowlist {
		for _, dns := range cert.DNSNames {
			for _, allowed := range cfg.mtlsAllowedDNS {
				if dns == allowed {
					return true
				}
			}
		}
	}
	// Check email addresses against allowlist
	if hasEmailAllowlist {
		for _, email := range cert.EmailAddresses {
			for _, allowed := range cfg.mtlsAllowedEmails {
				if email == allowed {
					return true
				}
			}
		}
	}
	s.logAuthFailure(r, "mtls_no_matching_identity")
	return false
}

func (s *collectorState) logAuthFailure(r *http.Request, reason string) {
	logJSON("warn", "collector_auth_failed", map[string]any{
		"path":        r.URL.Path,
		"method":      r.Method,
		"remote_addr": r.RemoteAddr,
		"reason":      reason,
	})
}

func jwtVerificationKey(raw string) any {
	if raw == "" {
		return nil
	}
	return parseJWTVerificationKey(raw)
}

func jwtSignatureAlgorithms(key any) []jose.SignatureAlgorithm {
	switch key.(type) {
	case []byte:
		return []jose.SignatureAlgorithm{jose.HS256, jose.HS384, jose.HS512}
	case *rsa.PublicKey:
		return []jose.SignatureAlgorithm{jose.RS256, jose.RS384, jose.RS512}
	case *ecdsa.PublicKey:
		return []jose.SignatureAlgorithm{jose.ES256, jose.ES384, jose.ES512}
	default:
		return nil
	}
}

// extractCryptoKey returns the key if it's an RSA or ECDSA public key, nil otherwise.
func extractCryptoKey(key any) any {
	switch k := key.(type) {
	case *rsa.PublicKey:
		return k
	case *ecdsa.PublicKey:
		return k
	}
	return nil
}

func parseJWTVerificationKey(raw string) any {
	block, _ := pem.Decode([]byte(raw))
	if block == nil {
		// Fail closed if the value looks like a PEM block (for example,
		// truncated or malformed PEM) instead of treating it as an HMAC secret.
		if strings.Contains(raw, "-----BEGIN ") {
			return nil
		}
		return []byte(raw)
	}

	if cert, err := x509.ParseCertificate(block.Bytes); err == nil {
		if k := extractCryptoKey(cert.PublicKey); k != nil {
			return k
		}
	}
	if pub, err := x509.ParsePKIXPublicKey(block.Bytes); err == nil {
		if k := extractCryptoKey(pub); k != nil {
			return k
		}
	}
	if certs, err := x509.ParseCertificates(block.Bytes); err == nil && len(certs) > 0 {
		if k := extractCryptoKey(certs[0].PublicKey); k != nil {
			return k
		}
	}
	// Never fall back to HMAC when input decoded as a PEM block; doing so would
	// allow algorithm-confusion attacks signing HS256/384/512 with public PEM text.
	return nil
}
