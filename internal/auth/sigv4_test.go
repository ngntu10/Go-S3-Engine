package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

func newTestVerifier(t *testing.T, now time.Time) (*Verifier, aws.Credentials) {
	t.Helper()
	masterKey := bytes.Repeat([]byte{0x42}, 32)
	cipher, err := NewSecretCipher(masterKey)
	if err != nil {
		t.Fatalf("NewSecretCipher: %v", err)
	}
	store := NewEncryptedMemoryStore(cipher)
	creds := aws.Credentials{
		AccessKeyID:     "minioadmin",
		SecretAccessKey: "super-secret-key-123",
	}
	if err := store.Put(creds.AccessKeyID, creds.SecretAccessKey); err != nil {
		t.Fatalf("store.Put: %v", err)
	}
	return &Verifier{
		Creds:  store,
		Region: "us-east-1",
		Now:    func() time.Time { return now },
	}, creds
}

func TestSigV4_MainFlowsWithRealAWSSigner(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	verifier, creds := newTestVerifier(t, now)
	signer := v4.NewSigner(func(s *v4.SignerOptions) {
		s.DisableURIPathEscaping = true // S3 does not double-encode URI path segments
	})

	// 1. Authorization Header flow (PUT object with spaces in key + query params + hex SHA-256)
	body := []byte("hello go-s3-engine")
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://localhost:9000/photos/my%20cat.jpg?partNumber=1&uploadId=abc", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	// aws-sdk-go-v2 S3 serializer populates RawPath before signing with DisableURIPathEscaping=true.
	req.URL.RawPath = "/photos/my%20cat.jpg"
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if err := signer.SignHTTP(ctx, creds, req, payloadHash, "s3", "us-east-1", now); err != nil {
		t.Fatalf("aws SignHTTP: %v", err)
	}

	res, err := verifier.VerifyRequest(req)
	if err != nil {
		t.Fatalf("VerifyRequest (header) failed: %v", err)
	}
	if res.AccessKeyID != creds.AccessKeyID || res.ExpectedPayloadSHA256 != payloadHash || res.IsPresigned {
		t.Fatalf("unexpected header auth result: %+v", res)
	}

	// 2. Presigned URL flow (GET with X-Amz-Expires=3600 & UNSIGNED-PAYLOAD)
	preReq, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost:9000/photos/my%20cat.jpg?X-Amz-Expires=3600", nil)
	if err != nil {
		t.Fatalf("NewRequest presign: %v", err)
	}
	preReq.URL.RawPath = "/photos/my%20cat.jpg"
	signedURL, signedHeaders, err := signer.PresignHTTP(ctx, creds, preReq, unsignedPayload, "s3", "us-east-1", now)
	if err != nil {
		t.Fatalf("aws PresignHTTP: %v", err)
	}
	incomingPre, err := http.NewRequestWithContext(ctx, http.MethodGet, signedURL, nil)
	if err != nil {
		t.Fatalf("NewRequest signedURL: %v", err)
	}
	for k, vals := range signedHeaders {
		for _, v := range vals {
			incomingPre.Header.Add(k, v)
		}
	}

	preRes, err := verifier.VerifyRequest(incomingPre)
	if err != nil {
		t.Fatalf("VerifyRequest (presigned) failed: %v", err)
	}
	if !preRes.IsPresigned || preRes.AccessKeyID != creds.AccessKeyID || preRes.ExpectedPayloadSHA256 != "" {
		t.Fatalf("unexpected presigned result: %+v", preRes)
	}

	// Verify log redaction strips presigned signature & Authorization header.
	redacted := RedactURL(incomingPre.URL)
	if strings.Contains(redacted, incomingPre.URL.Query().Get("X-Amz-Signature")) {
		t.Fatalf("RedactURL leaked signature: %s", redacted)
	}

	// 3. Core failure guards: skewed clock (>15m) & tampered signature
	verifier.Now = func() time.Time { return now.Add(20 * time.Minute) }
	if _, err := verifier.VerifyRequest(req); !errors.Is(err, ErrRequestTimeTooSkewed) {
		t.Fatalf("expected ErrRequestTimeTooSkewed, got %v", err)
	}

	verifier.Now = func() time.Time { return now }
	req.URL.Path = "/photos/tampered.jpg"
	req.URL.RawPath = ""
	if _, err := verifier.VerifyRequest(req); !errors.Is(err, ErrSignatureDoesNotMatch) {
		t.Fatalf("expected ErrSignatureDoesNotMatch, got %v", err)
	}
}
