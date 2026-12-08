package metadata

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

var (
	ErrInvalidContinuationToken = errors.New("invalid continuation token")
	ErrInvalidDelimiter         = errors.New("delimiter must be a single ASCII byte 0x01..0x7E")
)

// ContinuationToken represents a stateless HMAC-signed pagination cursor for ListObjectsV2.
type ContinuationToken struct {
	Key string `json:"k"`
	GTE bool   `json:"g,omitempty"` // true when resuming after a CommonPrefix (seek with >=)
}

// EncodeContinuationToken encodes and HMAC-signs a pagination cursor into a URL-safe string.
func EncodeContinuationToken(tok ContinuationToken, secret []byte) (string, error) {
	payload, err := json.Marshal(tok)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(payload)
	sig := mac.Sum(nil)

	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// DecodeContinuationToken verifies the HMAC signature and decodes a pagination cursor.
func DecodeContinuationToken(raw string, secret []byte) (ContinuationToken, error) {
	payloadB64, sigB64, ok := strings.Cut(raw, ".")
	if !ok || payloadB64 == "" || sigB64 == "" {
		return ContinuationToken{}, ErrInvalidContinuationToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return ContinuationToken{}, ErrInvalidContinuationToken
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return ContinuationToken{}, ErrInvalidContinuationToken
	}

	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(mac.Sum(nil), gotSig) {
		return ContinuationToken{}, ErrInvalidContinuationToken
	}

	var tok ContinuationToken
	if err := json.Unmarshal(payload, &tok); err != nil {
		return ContinuationToken{}, ErrInvalidContinuationToken
	}
	return tok, nil
}

// ValidateDelimiter enforces single ASCII char 0x01..0x7E (or 0 when unset) so incrementing
// the trailing delimiter byte always produces valid UTF-8 for PostgreSQL COLLATE "C" range scans.
func ValidateDelimiter(d string) (byte, error) {
	if d == "" {
		return 0, nil
	}
	if len(d) != 1 || d[0] < 0x01 || d[0] > 0x7E {
		return 0, ErrInvalidDelimiter
	}
	return d[0], nil
}

// PrefixUpperBound returns the smallest valid UTF-8 string strictly greater than every string
// starting with prefix (for B-tree range predicate: key >= prefix AND key < upper).
// For ASCII prefixes like "logs/", it returns ("logs0", true).
func PrefixUpperBound(prefix string) (string, bool) {
	s := prefix
	for len(s) > 0 {
		r, size := utf8.DecodeLastRuneInString(s)
		if r == utf8.RuneError && size == 1 {
			return "", false
		}
		head := s[:len(s)-size]
		next := r + 1
		if next == 0xD800 {
			next = 0xE000 // skip UTF-16 surrogate range (invalid in UTF-8)
		}
		if next <= utf8.MaxRune {
			return head + string(next), true
		}
		// Carry into the previous rune if last rune was utf8.MaxRune.
		s = head
	}
	return "", false
}
