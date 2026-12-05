package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	sigV4Algorithm     = "AWS4-HMAC-SHA256"
	sigV4Service       = "s3"
	sigV4Terminator    = "aws4_request"
	amzDateLayout      = "20060102T150405Z"
	maxClockSkew       = 15 * time.Minute
	maxPresignExpires  = 604800 // 7 days in seconds
	unsignedPayload    = "UNSIGNED-PAYLOAD"
)

var (
	ErrMissingAuth             = errors.New("missing authentication")
	ErrSignatureDoesNotMatch   = errors.New("signature does not match")
	ErrRequestTimeTooSkewed    = errors.New("request time too skewed")
	ErrExpiredPresignedURL     = errors.New("presigned url expired")
	ErrInvalidPresignedExpires = errors.New("invalid X-Amz-Expires")
	ErrMalformedAuth           = errors.New("malformed authorization")
)

// Result contains verified caller identity and streaming payload hash instructions.
type Result struct {
	AccessKeyID           string
	Region                string
	PayloadHash           string // raw header value (hex, UNSIGNED-PAYLOAD, or STREAMING-*)
	ExpectedPayloadSHA256 string // non-empty only when PayloadHash is a 64-char hex SHA-256 digest
	IsPresigned           bool
	IsChunked             bool
	RequestTime           time.Time
}

// Verifier validates AWS Signature Version 4 requests (Authorization header & Presigned URL).
type Verifier struct {
	Creds  CredentialStore
	Region string // optional; if non-empty, requests must match this region
	Now    func() time.Time
}

// VerifyRequest authenticates r without reading r.Body (safe for Expect: 100-continue and large streams).
func (v *Verifier) VerifyRequest(r *http.Request) (Result, error) {
	if r.URL != nil && r.URL.Query().Has("X-Amz-Algorithm") {
		return v.verifyPresigned(r)
	}
	if r.Header.Get("Authorization") != "" {
		return v.verifyHeader(r)
	}
	return Result{}, ErrMissingAuth
}

func (v *Verifier) now() time.Time {
	if v.Now != nil {
		return v.Now().UTC()
	}
	return time.Now().UTC()
}

func (v *Verifier) verifyHeader(r *http.Request) (Result, error) {
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authHeader, sigV4Algorithm+" ") {
		return Result{}, ErrMalformedAuth
	}

	params := parseAuthParams(strings.TrimSpace(authHeader[len(sigV4Algorithm):]))
	cred := params["Credential"]
	signedHeadersRaw := params["SignedHeaders"]
	providedSig := strings.ToLower(params["Signature"])
	if cred == "" || signedHeadersRaw == "" || providedSig == "" {
		return Result{}, ErrMalformedAuth
	}

	accessKey, dateStamp, region, err := parseCredentialScope(cred)
	if err != nil {
		return Result{}, err
	}
	if v.Region != "" && region != v.Region {
		return Result{}, ErrSignatureDoesNotMatch
	}

	amzDate := r.Header.Get("X-Amz-Date")
	if amzDate == "" {
		return Result{}, ErrMalformedAuth
	}
	reqTime, err := time.Parse(amzDateLayout, amzDate)
	if err != nil {
		return Result{}, ErrMalformedAuth
	}
	if reqTime.UTC().Format("20060102") != dateStamp {
		return Result{}, ErrSignatureDoesNotMatch
	}
	if absDuration(v.now().Sub(reqTime)) > maxClockSkew {
		return Result{}, ErrRequestTimeTooSkewed
	}

	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		return Result{}, ErrMalformedAuth
	}

	secretKey, err := v.Creds.GetSecretKey(r.Context(), accessKey)
	if err != nil {
		return Result{}, err
	}

	signedHeaders := splitSignedHeaders(signedHeadersRaw)
	canonicalReq := buildCanonicalRequest(r, signedHeaders, payloadHash, false)
	expectedSig := computeSignature(secretKey, dateStamp, region, amzDate, canonicalReq)

	if !hmac.Equal([]byte(expectedSig), []byte(providedSig)) {
		return Result{}, ErrSignatureDoesNotMatch
	}

	res := Result{
		AccessKeyID: accessKey,
		Region:      region,
		PayloadHash: payloadHash,
		IsPresigned: false,
		IsChunked:   strings.HasPrefix(payloadHash, "STREAMING-"),
		RequestTime: reqTime,
	}
	if isHexSHA256(payloadHash) {
		res.ExpectedPayloadSHA256 = strings.ToLower(payloadHash)
	}
	return res, nil
}

func (v *Verifier) verifyPresigned(r *http.Request) (Result, error) {
	q := r.URL.Query()
	if q.Get("X-Amz-Algorithm") != sigV4Algorithm {
		return Result{}, ErrMalformedAuth
	}

	cred := q.Get("X-Amz-Credential")
	amzDate := q.Get("X-Amz-Date")
	expiresStr := q.Get("X-Amz-Expires")
	signedHeadersRaw := q.Get("X-Amz-SignedHeaders")
	providedSig := strings.ToLower(q.Get("X-Amz-Signature"))
	if cred == "" || amzDate == "" || expiresStr == "" || signedHeadersRaw == "" || providedSig == "" {
		return Result{}, ErrMalformedAuth
	}

	accessKey, dateStamp, region, err := parseCredentialScope(cred)
	if err != nil {
		return Result{}, err
	}
	if v.Region != "" && region != v.Region {
		return Result{}, ErrSignatureDoesNotMatch
	}

	expiresSec, err := strconv.ParseInt(expiresStr, 10, 64)
	if err != nil || expiresSec < 1 || expiresSec > maxPresignExpires {
		return Result{}, ErrInvalidPresignedExpires
	}

	reqTime, err := time.Parse(amzDateLayout, amzDate)
	if err != nil {
		return Result{}, ErrMalformedAuth
	}
	if reqTime.UTC().Format("20060102") != dateStamp {
		return Result{}, ErrSignatureDoesNotMatch
	}

	now := v.now()
	if reqTime.Sub(now) > maxClockSkew {
		return Result{}, ErrRequestTimeTooSkewed
	}
	if now.After(reqTime.Add(time.Duration(expiresSec) * time.Second)) {
		return Result{}, ErrExpiredPresignedURL
	}

	secretKey, err := v.Creds.GetSecretKey(r.Context(), accessKey)
	if err != nil {
		return Result{}, err
	}

	signedHeaders := splitSignedHeaders(signedHeadersRaw)
	canonicalReq := buildCanonicalRequest(r, signedHeaders, unsignedPayload, true)
	expectedSig := computeSignature(secretKey, dateStamp, region, amzDate, canonicalReq)

	if !hmac.Equal([]byte(expectedSig), []byte(providedSig)) {
		return Result{}, ErrSignatureDoesNotMatch
	}

	return Result{
		AccessKeyID: accessKey,
		Region:      region,
		PayloadHash: unsignedPayload,
		IsPresigned: true,
		RequestTime: reqTime,
	}, nil
}

func buildCanonicalRequest(r *http.Request, signedHeaders []string, payloadHash string, excludeSignatureParam bool) string {
	uri := canonicalURI(r.URL)
	query := canonicalQueryString(r.URL.RawQuery, excludeSignatureParam)
	headers, signedList := canonicalHeaders(r, signedHeaders)

	return strings.Join([]string{
		r.Method,
		uri,
		query,
		headers,
		signedList,
		payloadHash,
	}, "\n")
}

// canonicalURI encodes each path segment per S3 SigV4 rules without double-encoding.
func canonicalURI(u *url.URL) string {
	raw := u.RawPath
	if raw == "" {
		raw = u.Path
	}
	if raw == "" {
		return "/"
	}

	segments := strings.Split(raw, "/")
	for i, seg := range segments {
		decoded, err := url.PathUnescape(seg)
		if err != nil {
			decoded = seg
		}
		segments[i] = awsURIEncode(decoded)
	}
	return strings.Join(segments, "/")
}

func canonicalQueryString(rawQuery string, excludeSignature bool) string {
	if rawQuery == "" {
		return ""
	}
	type kv struct {
		k string
		v string
	}
	var pairs []kv
	for _, part := range strings.Split(rawQuery, "&") {
		if part == "" {
			continue
		}
		rawK, rawV, _ := strings.Cut(part, "=")
		k, err := url.QueryUnescape(rawK)
		if err != nil {
			k = rawK
		}
		if excludeSignature && k == "X-Amz-Signature" {
			continue
		}
		v, err := url.QueryUnescape(rawV)
		if err != nil {
			v = rawV
		}
		pairs = append(pairs, kv{k: awsURIEncode(k), v: awsURIEncode(v)})
	}

	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})

	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func canonicalHeaders(r *http.Request, signedHeaders []string) (string, string) {
	sorted := make([]string, len(signedHeaders))
	copy(sorted, signedHeaders)
	sort.Strings(sorted)

	var b strings.Builder
	for _, name := range sorted {
		var val string
		switch name {
		case "host":
			val = strings.TrimSpace(r.Host)
			if val == "" {
				val = strings.TrimSpace(r.Header.Get("Host"))
			}
		case "content-length":
			vals := r.Header.Values(name)
			if len(vals) > 0 {
				cleaned := make([]string, len(vals))
				for i, v := range vals {
					cleaned[i] = collapseSpaces(v)
				}
				val = strings.Join(cleaned, ",")
			} else if r.ContentLength >= 0 {
				val = strconv.FormatInt(r.ContentLength, 10)
			}
		default:
			vals := r.Header.Values(name)
			cleaned := make([]string, len(vals))
			for i, v := range vals {
				cleaned[i] = collapseSpaces(v)
			}
			val = strings.Join(cleaned, ",")
		}
		b.WriteString(name)
		b.WriteByte(':')
		b.WriteString(val)
		b.WriteByte('\n')
	}
	return b.String(), strings.Join(sorted, ";")
}

func computeSignature(secretKey, dateStamp, region, amzDate, canonicalReq string) string {
	reqHash := sha256.Sum256([]byte(canonicalReq))
	scope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, sigV4Service, sigV4Terminator)
	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		hex.EncodeToString(reqHash[:]),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, sigV4Service)
	kSigning := hmacSHA256(kService, sigV4Terminator)

	return hex.EncodeToString(hmacSHA256(kSigning, stringToSign))
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

func parseAuthParams(s string) map[string]string {
	out := make(map[string]string, 3)
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if ok {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

func parseCredentialScope(cred string) (accessKey, dateStamp, region string, err error) {
	parts := strings.Split(cred, "/")
	if len(parts) != 5 || parts[3] != sigV4Service || parts[4] != sigV4Terminator {
		return "", "", "", ErrMalformedAuth
	}
	if parts[0] == "" || len(parts[1]) != 8 || parts[2] == "" {
		return "", "", "", ErrMalformedAuth
	}
	return parts[0], parts[1], parts[2], nil
}

func splitSignedHeaders(raw string) []string {
	parts := strings.Split(raw, ";")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.ToLower(strings.TrimSpace(p))
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func collapseSpaces(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// awsURIEncode implements RFC 3986 encoding required by AWS SigV4.
func awsURIEncode(s string) string {
	const upperHex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(upperHex[c>>4])
			b.WriteByte(upperHex[c&0x0f])
		}
	}
	return b.String()
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}
