package auth

import (
	"net/url"
	"strings"
)

// RedactURL returns a log-safe URL string with presigned credentials and signatures masked.
func RedactURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	if u.RawQuery == "" {
		return u.Path
	}
	q := u.Query()
	for _, k := range []string{"X-Amz-Signature", "X-Amz-Credential", "X-Amz-Security-Token"} {
		if q.Has(k) {
			q.Set(k, "REDACTED")
		}
	}
	return u.Path + "?" + q.Encode()
}

// RedactHeader masks sensitive auth headers before logging.
func RedactHeader(name, value string) string {
	switch strings.ToLower(name) {
	case "authorization", "x-amz-security-token":
		return "REDACTED"
	default:
		return value
	}
}
