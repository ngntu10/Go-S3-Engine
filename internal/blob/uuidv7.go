package blob

import (
	"fmt"

	"github.com/google/uuid"
)

// NewUUIDv7 generates an RFC 9562 UUIDv7 string using github.com/google/uuid.
// Note: Directory sharding MUST use the last 4 hex characters (random bits), never the timestamp prefix.
func NewUUIDv7() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("generate uuidv7: %w", err)
	}
	return id.String(), nil
}

// ValidateBlobID verifies that id is a canonical lowercase 36-char UUID string
// and prevents path traversal when constructing on-disk paths.
func ValidateBlobID(id string) error {
	if len(id) != 36 {
		return ErrInvalidBlobID
	}
	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		return ErrInvalidBlobID
	}
	return nil
}

// ShardDirs returns the two-level sharding directories derived from the LAST 4 hex chars of blobID.
// Example: "0193c8a1-7e20-7b14-9a42-3f81c2e97b4e" -> ("7b", "4e").
func ShardDirs(blobID string) (string, string, error) {
	if err := ValidateBlobID(blobID); err != nil {
		return "", "", err
	}
	return blobID[32:34], blobID[34:36], nil
}
