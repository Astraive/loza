package atrest

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"strings"

	"golang.org/x/crypto/hkdf"
)

const (
	// Prefix marks legacy ciphertexts that were sealed with no additional
	// authenticated data. It is retained so data written before context binding
	// was introduced remains decryptable.
	Prefix = "enc:"

	// ContextPrefix marks ciphertexts whose AEAD additional data binds them to
	// the location (field/table/record) they were produced for.
	ContextPrefix = "enc:v2:"

	// DefaultContext is used by the context-free helper functions. Callers that
	// know the storage location should use the *WithContext variants instead so
	// a value cannot be replayed or swapped into a different location.
	DefaultContext = "loza:default"

	aadDomain = "loza-atrest-v1/context/"
)

var (
	prefixBytes        = []byte(Prefix)
	contextPrefixBytes = []byte(ContextPrefix)
)

var errEmptyKey = errors.New("atrest: encryption key must not be empty")

// ErrMissingPrefix indicates that data passed to DecryptBytes lacked the
// encryption prefix while a decryption key was configured. Returning such data
// verbatim would let an unauthenticated value be treated as trusted plaintext.
var ErrMissingPrefix = errors.New("atrest: data is missing encryption prefix")

// Cipher is an immutable, concurrency-safe AES-256-GCM cipher derived once from
// a non-empty storage encryption key via HKDF-SHA256.
type Cipher struct {
	aead       cipher.AEAD
	defaultAAD []byte
}

// NewCipher validates key and derives the HKDF-SHA256 / AES-256-GCM cipher once
// for reuse across many encrypt and decrypt calls.
func NewCipher(key string) (*Cipher, error) {
	if strings.TrimSpace(key) == "" {
		return nil, errEmptyKey
	}
	aead, err := buildAEAD(key)
	if err != nil {
		return nil, err
	}
	return &Cipher{
		aead:       aead,
		defaultAAD: contextAAD(DefaultContext),
	}, nil
}

// EncryptString encrypts plain using DefaultContext and returns a prefixed,
// base64-encoded blob.
func (c *Cipher) EncryptString(plain []byte) (string, error) {
	if c == nil || c.aead == nil {
		return "", errEmptyKey
	}
	return c.encryptStringWithAAD(plain, c.defaultAAD)
}

// EncryptStringWithContext encrypts plain, binding the ciphertext to context
// via AEAD additional authenticated data.
func (c *Cipher) EncryptStringWithContext(plain []byte, context string) (string, error) {
	if c == nil || c.aead == nil {
		return "", errEmptyKey
	}
	return c.encryptStringWithAAD(plain, c.aadForContext(context))
}

// EncryptBytes is the byte-oriented form of Cipher.EncryptString.
func (c *Cipher) EncryptBytes(plain []byte) ([]byte, error) {
	if c == nil || c.aead == nil {
		return nil, errEmptyKey
	}
	return c.encryptBytesWithAAD(plain, c.defaultAAD)
}

// EncryptBytesWithContext is the byte-oriented form of Cipher.EncryptStringWithContext.
func (c *Cipher) EncryptBytesWithContext(plain []byte, context string) ([]byte, error) {
	if c == nil || c.aead == nil {
		return nil, errEmptyKey
	}
	return c.encryptBytesWithAAD(plain, c.aadForContext(context))
}

// DecryptBytes decrypts a blob produced by EncryptString / EncryptBytes using
// DefaultContext, and accepts legacy Prefix ciphertexts sealed with nil AAD.
func (c *Cipher) DecryptBytes(data []byte) ([]byte, error) {
	if c == nil || c.aead == nil {
		return nil, errEmptyKey
	}
	return c.decryptWithAAD(data, c.defaultAAD)
}

// DecryptBytesWithContext decrypts a blob requiring the same context used to
// seal it, while accepting legacy Prefix ciphertexts for backward compatibility.
func (c *Cipher) DecryptBytesWithContext(data []byte, context string) ([]byte, error) {
	if c == nil || c.aead == nil {
		return nil, errEmptyKey
	}
	return c.decryptWithAAD(data, c.aadForContext(context))
}

func (c *Cipher) aadForContext(context string) []byte {
	if c != nil && context == DefaultContext {
		return c.defaultAAD
	}
	return contextAAD(context)
}

func (c *Cipher) encryptStringWithAAD(plain, aad []byte) (string, error) {
	out, err := c.encryptBytesWithAAD(plain, aad)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func (c *Cipher) encryptBytesWithAAD(plain, aad []byte) ([]byte, error) {
	if c == nil || c.aead == nil {
		return nil, errEmptyKey
	}
	sealed, err := sealWithAAD(c.aead, plain, aad)
	if err != nil {
		return nil, err
	}
	encodedLen := base64.StdEncoding.EncodedLen(len(sealed))
	out := make([]byte, len(ContextPrefix)+encodedLen)
	copy(out, ContextPrefix)
	base64.StdEncoding.Encode(out[len(ContextPrefix):], sealed)
	return out, nil
}

func (c *Cipher) decryptWithAAD(data, aad []byte) ([]byte, error) {
	if c == nil || c.aead == nil {
		return nil, errEmptyKey
	}
	raw := bytes.TrimSpace(data)
	legacy := false
	var body []byte
	switch {
	case bytes.HasPrefix(raw, contextPrefixBytes):
		body = raw[len(contextPrefixBytes):]
	case bytes.HasPrefix(raw, prefixBytes):
		body = raw[len(prefixBytes):]
		legacy = true
	default:
		return nil, ErrMissingPrefix
	}
	payload := make([]byte, base64.StdEncoding.DecodedLen(len(body)))
	n, err := base64.StdEncoding.Decode(payload, body)
	if err != nil {
		return nil, err
	}
	payload = payload[:n]
	nonceSize := c.aead.NonceSize()
	if len(payload) < nonceSize {
		return nil, io.ErrUnexpectedEOF
	}
	nonce := payload[:nonceSize]
	var openAAD []byte
	if !legacy {
		openAAD = aad
	}
	return c.aead.Open(nil, nonce, payload[nonceSize:], openAAD)
}

// contextAAD derives the additional authenticated data that cryptographically
// binds a ciphertext to its location. The identical context must be supplied at
// decryption time; a ciphertext sealed for one context fails authentication
// when opened under another.
func contextAAD(context string) []byte {
	return []byte(aadDomain + context)
}

// EncryptString encrypts plain under key using DefaultContext and returns a
// prefixed, base64-encoded blob. Prefer EncryptStringWithContext so the
// ciphertext is bound to the specific location it is stored in.
func EncryptString(plain []byte, key string) (string, error) {
	return EncryptStringWithContext(plain, key, DefaultContext)
}

// EncryptStringWithContext encrypts plain under key, binding the ciphertext to
// context via AEAD additional authenticated data. An empty key is rejected.
func EncryptStringWithContext(plain []byte, key, context string) (string, error) {
	c, err := NewCipher(key)
	if err != nil {
		return "", err
	}
	return c.EncryptStringWithContext(plain, context)
}

// EncryptBytes is the byte-oriented form of EncryptString.
func EncryptBytes(plain []byte, key string) ([]byte, error) {
	return EncryptBytesWithContext(plain, key, DefaultContext)
}

// EncryptBytesWithContext is the byte-oriented form of EncryptStringWithContext.
func EncryptBytesWithContext(plain []byte, key, context string) ([]byte, error) {
	c, err := NewCipher(key)
	if err != nil {
		return nil, err
	}
	return c.EncryptBytesWithContext(plain, context)
}

// DecryptBytes decrypts a blob produced by EncryptString. It also accepts
// legacy Prefix ciphertexts (sealed with nil AAD) so previously written data
// remains readable; newly written ciphertext is always context bound.
func DecryptBytes(data []byte, key string) ([]byte, error) {
	return DecryptBytesWithContext(data, key, DefaultContext)
}

// DecryptBytesWithContext decrypts a blob, requiring the same context that was
// used to encrypt it. Legacy Prefix ciphertexts are accepted for backward
// compatibility regardless of context because they carry no binding.
func DecryptBytesWithContext(data []byte, key, context string) ([]byte, error) {
	raw := bytes.TrimSpace(data)
	hasPrefix := bytes.HasPrefix(raw, prefixBytes)
	if !hasPrefix {
		// Plaintext (written with encryption disabled) needs no key. When a
		// key is configured, unprefixed data must not be trusted as plaintext:
		// anything written to the store could otherwise inject a value that
		// bypasses decryption and authentication entirely.
		if strings.TrimSpace(key) != "" {
			return nil, ErrMissingPrefix
		}
		return append([]byte(nil), data...), nil
	}
	if strings.TrimSpace(key) == "" {
		// Encrypted data with no key cannot be decrypted; fail closed rather
		// than returning the undecorated ciphertext as if it were plaintext.
		return nil, errEmptyKey
	}
	c, err := NewCipher(key)
	if err != nil {
		return nil, err
	}
	return c.DecryptBytesWithContext(data, context)
}

// sealWithAAD generates a fresh nonce and returns nonce||ciphertext||tag with
// aad authenticated in a single pre-sized buffer, so a value sealed for one
// context cannot be opened for another.
func sealWithAAD(aead cipher.AEAD, plain, aad []byte) ([]byte, error) {
	nonceSize := aead.NonceSize()
	buf := make([]byte, nonceSize, nonceSize+len(plain)+aead.Overhead())
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return nil, err
	}
	return aead.Seal(buf, buf, plain, aad), nil
}

func buildAEAD(key string) (cipher.AEAD, error) {
	derived := make([]byte, 32)
	reader := hkdf.New(sha256.New, []byte(key), []byte("loza-at-rest-v1"), []byte("aes-256-gcm"))
	if _, err := io.ReadFull(reader, derived); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(derived)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
