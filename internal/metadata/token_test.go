package metadata

import (
	"errors"
	"testing"
)

func TestContinuationTokenAndPrefixUpperBound(t *testing.T) {
	secret := []byte("test-hmac-secret-key")

	// 1. Encode -> Decode round-trip preserving resumeGTE flag
	orig := ContinuationToken{Key: "logs0", GTE: true}
	raw, err := EncodeContinuationToken(orig, secret)
	if err != nil {
		t.Fatalf("EncodeContinuationToken: %v", err)
	}
	got, err := DecodeContinuationToken(raw, secret)
	if err != nil {
		t.Fatalf("DecodeContinuationToken: %v", err)
	}
	if got != orig {
		t.Fatalf("got %+v, want %+v", got, orig)
	}

	// Tampered token must fail HMAC verification.
	if _, err := DecodeContinuationToken(raw+"x", secret); !errors.Is(err, ErrInvalidContinuationToken) {
		t.Fatalf("expected ErrInvalidContinuationToken, got %v", err)
	}

	// 2. PrefixUpperBound for ASCII delimiter seek-jump ("logs/" -> "logs0")
	upper, ok := PrefixUpperBound("logs/")
	if !ok || upper != "logs0" {
		t.Fatalf("PrefixUpperBound(logs/) = (%q, %v), want (\"logs0\", true)", upper, ok)
	}
}
