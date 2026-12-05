package auth

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"sync"
)

var (
	ErrInvalidAccessKeyID = errors.New("invalid access key id")
	ErrInvalidMasterKey   = errors.New("master key must be 32 bytes for AES-256-GCM")
)

// CredentialStore retrieves the decrypted secret key for a given Access Key ID.
type CredentialStore interface {
	GetSecretKey(ctx context.Context, accessKeyID string) (string, error)
}

// SecretCipher encrypts and decrypts stored secret access keys using AES-256-GCM.
type SecretCipher struct {
	aead cipher.AEAD
}

// NewSecretCipher constructs an AES-256-GCM cipher from a 32-byte master key.
func NewSecretCipher(masterKey []byte) (*SecretCipher, error) {
	if len(masterKey) != 32 {
		return nil, ErrInvalidMasterKey
	}
	block, err := aes.NewCipher(masterKey)
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm: %w", err)
	}
	return &SecretCipher{aead: aead}, nil
}

// Encrypt encrypts plaintext into a base64-encoded nonce||ciphertext string.
func (c *SecretCipher) Encrypt(plaintext string) (string, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generate nonce: %w", err)
	}
	sealed := c.aead.Seal(nonce, nonce, []byte(plaintext), nil)
	return base64.StdEncoding.EncodeToString(sealed), nil
}

// Decrypt decodes and decrypts a base64-encoded nonce||ciphertext string.
func (c *SecretCipher) Decrypt(encoded string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("decode ciphertext: %w", err)
	}
	ns := c.aead.NonceSize()
	if len(raw) < ns {
		return "", errors.New("ciphertext too short")
	}
	plain, err := c.aead.Open(nil, raw[:ns], raw[ns:], nil)
	if err != nil {
		return "", fmt.Errorf("decrypt secret: %w", err)
	}
	return string(plain), nil
}

// EncryptedMemoryStore keeps credentials in memory with secrets encrypted at rest via AES-256-GCM.
type EncryptedMemoryStore struct {
	mu      sync.RWMutex
	cipher  *SecretCipher
	secrets map[string]string // accessKeyID -> encrypted secret
}

// NewEncryptedMemoryStore creates an in-memory CredentialStore protected by cipher.
func NewEncryptedMemoryStore(c *SecretCipher) *EncryptedMemoryStore {
	return &EncryptedMemoryStore{
		cipher:  c,
		secrets: make(map[string]string),
	}
}

// Put encrypts and stores an access/secret key pair.
func (s *EncryptedMemoryStore) Put(accessKeyID, secretKey string) error {
	enc, err := s.cipher.Encrypt(secretKey)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.secrets[accessKeyID] = enc
	s.mu.Unlock()
	return nil
}

// GetSecretKey looks up and decrypts the secret key for accessKeyID.
func (s *EncryptedMemoryStore) GetSecretKey(_ context.Context, accessKeyID string) (string, error) {
	s.mu.RLock()
	enc, ok := s.secrets[accessKeyID]
	s.mu.RUnlock()
	if !ok {
		return "", ErrInvalidAccessKeyID
	}
	return s.cipher.Decrypt(enc)
}
