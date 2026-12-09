package service

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/ngntu10/Go-S3-Engine/internal/metadata"
)

const (
	MaxObjectKeyBytes = 1024
)

var (
	ErrInvalidBucketName = errors.New("invalid bucket name")
	ErrInvalidKey        = errors.New("invalid object key")
	ErrKeyTooLong        = errors.New("object key exceeds 1024 UTF-8 bytes")
	ErrSlowDown          = errors.New("slow down")
	ErrNotModified       = errors.New("not modified")
	ErrInvalidRange      = errors.New("invalid byte range")
	ErrInvalidPartNumber = errors.New("part number must be between 1 and 10000")
)

// ValidateBucketName enforces S3 bucket naming rules:
// 3-63 chars, lowercase letters, digits, '.', '-', start/end alphanumeric, no "..", not an IPv4 address.
func ValidateBucketName(name string) error {
	if len(name) < 3 || len(name) > 63 {
		return ErrInvalidBucketName
	}
	if !isLowerAlphaNum(name[0]) || !isLowerAlphaNum(name[len(name)-1]) {
		return ErrInvalidBucketName
	}
	if strings.Contains(name, "..") {
		return ErrInvalidBucketName
	}
	for i := range len(name) {
		c := name[i]
		if !isLowerAlphaNum(c) && c != '.' && c != '-' {
			return ErrInvalidBucketName
		}
	}
	if net.ParseIP(name) != nil {
		return ErrInvalidBucketName
	}
	return nil
}

func isLowerAlphaNum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}

// ValidateObjectKey enforces non-empty keys up to 1,024 UTF-8 bytes.
func ValidateObjectKey(key string) error {
	if key == "" {
		return ErrInvalidKey
	}
	if len(key) > MaxObjectKeyBytes {
		return ErrKeyTooLong
	}
	return nil
}

// Conditionals holds HTTP conditional headers for GET/HEAD requests.
type Conditionals struct {
	IfMatch         string
	IfNoneMatch     string
	IfModifiedSince *time.Time
}

// EvaluateConditionals evaluates S3 / RFC 9110 conditional headers in standard precedence:
// 1. If-Match -> 412 PreconditionFailed
// 2. If-None-Match -> 304 Not Modified
// 3. If-Modified-Since (only when If-None-Match is absent) -> 304 Not Modified
func EvaluateConditionals(obj metadata.Object, cond Conditionals) error {
	etag := normalizeETag(obj.ETag)

	if cond.IfMatch != "" {
		if !etagMatches(cond.IfMatch, etag) {
			return metadata.ErrPreconditionFailed
		}
	}

	if cond.IfNoneMatch != "" {
		if etagMatches(cond.IfNoneMatch, etag) {
			return ErrNotModified
		}
		return nil
	}

	if cond.IfModifiedSince != nil {
		// HTTP-date has 1-second resolution; truncate LastModified to seconds for exact comparison.
		lastMod := obj.LastModified.UTC().Truncate(time.Second)
		since := cond.IfModifiedSince.UTC().Truncate(time.Second)
		if !lastMod.After(since) {
			return ErrNotModified
		}
	}
	return nil
}

func normalizeETag(e string) string {
	e = strings.TrimSpace(e)
	e = strings.TrimPrefix(e, "W/")
	return strings.Trim(e, `"`)
}

func etagMatches(headerVal, objETag string) bool {
	for _, candidate := range strings.Split(headerVal, ",") {
		c := strings.TrimSpace(candidate)
		if c == "*" {
			return true
		}
		if normalizeETag(c) == objETag {
			return true
		}
	}
	return false
}

// ByteRange represents an inclusive byte range [Start, End] within an object.
type ByteRange struct {
	Start int64
	End   int64
}

// Length returns the number of bytes in the inclusive range.
func (r ByteRange) Length() int64 {
	return r.End - r.Start + 1
}

// ParseSingleRange parses an HTTP Range header supporting single byte ranges:
// "bytes=a-b", "bytes=a-", and "bytes=-n". Multi-range headers are rejected as ErrInvalidRange.
func ParseSingleRange(header string, totalSize int64) (ByteRange, error) {
	if totalSize <= 0 {
		return ByteRange{}, ErrInvalidRange
	}
	h := strings.TrimSpace(header)
	if !strings.HasPrefix(h, "bytes=") {
		return ByteRange{}, ErrInvalidRange
	}
	spec := strings.TrimSpace(h[len("bytes="):])
	if spec == "" || strings.Contains(spec, ",") {
		return ByteRange{}, ErrInvalidRange
	}

	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		return ByteRange{}, ErrInvalidRange
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)

	// Suffix range: "bytes=-n" (last n bytes).
	if startStr == "" {
		n, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || n <= 0 {
			return ByteRange{}, ErrInvalidRange
		}
		if n > totalSize {
			n = totalSize
		}
		return ByteRange{Start: totalSize - n, End: totalSize - 1}, nil
	}

	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 || start >= totalSize {
		return ByteRange{}, ErrInvalidRange
	}

	// Open-ended range: "bytes=a-"
	if endStr == "" {
		return ByteRange{Start: start, End: totalSize - 1}, nil
	}

	end, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < start {
		return ByteRange{}, ErrInvalidRange
	}
	if end >= totalSize {
		end = totalSize - 1
	}
	return ByteRange{Start: start, End: end}, nil
}
