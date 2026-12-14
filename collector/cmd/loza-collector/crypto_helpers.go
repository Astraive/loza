package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"strings"
)

const encryptedBlobPrefix = "enc:"

var encryptedBlobPrefixBytes = []byte(encryptedBlobPrefix)

func encryptionEnabled(key string) bool {
	return strings.TrimSpace(key) != ""
}

// blobCipher caches a SHA-256 derived AES-256-GCM AEAD handle for encrypting
// and decrypting collector blobs (such as durable spool records) without
// repeating key derivation and cipher initialization on every record.
type blobCipher struct {
	key  string
	aead cipher.AEAD
}

func newBlobCipher(key string) (*blobCipher, error) {
	aead, err := buildAEAD(key)
	if err != nil {
		return nil, err
	}
	return &blobCipher{
		key:  key,
		aead: aead,
	}, nil
}

func (c *blobCipher) encrypt(plain []byte) ([]byte, error) {
	nonceSize := c.aead.NonceSize()
	sealed := make([]byte, nonceSize, nonceSize+len(plain)+c.aead.Overhead())
	if _, err := io.ReadFull(rand.Reader, sealed); err != nil {
		return nil, err
	}
	sealed = c.aead.Seal(sealed, sealed, plain, nil)
	out := make([]byte, len(encryptedBlobPrefix)+base64.StdEncoding.EncodedLen(len(sealed)))
	copy(out, encryptedBlobPrefix)
	base64.StdEncoding.Encode(out[len(encryptedBlobPrefix):], sealed)
	return out, nil
}

func (c *blobCipher) decrypt(data []byte) ([]byte, error) {
	raw := bytes.TrimSpace(data)
	if !bytes.HasPrefix(raw, encryptedBlobPrefixBytes) {
		return nil, fmt.Errorf("stored blob is missing %q prefix while encryption is enabled", encryptedBlobPrefix)
	}
	body := raw[len(encryptedBlobPrefix):]
	payload := make([]byte, base64.StdEncoding.DecodedLen(len(body)))
	n, err := base64.StdEncoding.Decode(payload, body)
	if err != nil {
		return nil, err
	}
	payload = payload[:n]
	nonceSize := c.aead.NonceSize()
	if len(payload) < nonceSize {
		return nil, fmt.Errorf("encrypted payload too short")
	}
	nonce := payload[:nonceSize]
	ciphertext := payload[nonceSize:]
	return c.aead.Open(nil, nonce, ciphertext, nil)
}

func encryptBlob(plain []byte, key string) ([]byte, error) {
	c, err := newBlobCipher(key)
	if err != nil {
		return nil, err
	}
	return c.encrypt(plain)
}

// decryptBlob decrypts a blob written by encryptBlob.
//
// When an encryption key is configured, every stored blob is expected to carry
// the encryptedBlobPrefix. Unprefixed data is rejected with an error: returning
// it as plaintext would let anyone able to modify stored blobs downgrade an
// encrypted value to arbitrary plaintext simply by stripping the (unauthenticated)
// prefix. When no key is configured, data is treated as plaintext and returned
// unchanged.
func decryptBlob(data []byte, key string) ([]byte, error) {
	raw := bytes.TrimSpace(data)
	if !bytes.HasPrefix(raw, encryptedBlobPrefixBytes) {
		if encryptionEnabled(key) {
			return nil, fmt.Errorf("stored blob is missing %q prefix while encryption is enabled", encryptedBlobPrefix)
		}
		return data, nil
	}
	c, err := newBlobCipher(key)
	if err != nil {
		return nil, err
	}
	return c.decrypt(raw)
}

func buildAEAD(key string) (cipher.AEAD, error) {
	sum := sha256.Sum256([]byte(key))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
