package redaction

import (
	"github.com/astraive/loza/sdks/go/src/core"
)

// DefaultRedactor returns a Redactor that replaces common sensitive keys.
func DefaultRedactor() core.Redactor {
	return core.DefaultRedactor()
}

// RedactKeys returns a Redactor that replaces values for the given keys.
func RedactKeys(keys ...string) core.Redactor {
	return core.RedactKeys(keys...)
}

// HashKeys returns a Redactor that hashes values for the given keys.
func HashKeys(keys ...string) core.Redactor {
	return core.HashKeys(keys...)
}

// HashKeysWithSecret returns a Redactor that hashes values with a caller-supplied
// secret, producing stable digests across processes and restarts.
func HashKeysWithSecret(secret []byte, keys ...string) core.Redactor {
	return core.HashKeysWithSecret(secret, keys...)
}

// MaskKeys returns a Redactor that partially masks values for given keys.
func MaskKeys(keys ...string) core.Redactor {
	return core.MaskKeys(keys...)
}

// DropKeys returns a Redactor that removes fields with the given keys.
func DropKeys(keys ...string) core.Redactor {
	return core.DropKeys(keys...)
}

// ComposeRedactors combines multiple redactors; the first match wins.
func ComposeRedactors(redactors ...core.Redactor) core.Redactor {
	return core.ComposeRedactors(redactors...)
}

// RedactKeyPatterns returns a Redactor that redacts values for keys matching case-insensitive regex patterns.
func RedactKeyPatterns(patterns ...string) core.Redactor {
	return core.RedactKeyPatterns(patterns...)
}

// TryRedactKeyPatterns is like RedactKeyPatterns but returns an error on invalid regex syntax.
func TryRedactKeyPatterns(patterns ...string) (core.Redactor, error) {
	return core.TryRedactKeyPatterns(patterns...)
}

// RedactValuePatterns returns a Redactor that redacts string values matching case-sensitive regex patterns.
func RedactValuePatterns(patterns ...string) core.Redactor {
	return core.RedactValuePatterns(patterns...)
}

// TryRedactValuePatterns is like RedactValuePatterns but returns an error on invalid regex syntax.
func TryRedactValuePatterns(patterns ...string) (core.Redactor, error) {
	return core.TryRedactValuePatterns(patterns...)
}
