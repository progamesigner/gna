// Package secret encrypts credentials before they reach the database, so a leaked
// database file or backup does not leak tokens. The key comes from GNA_SECRET_KEY.
package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// The prefix names the format, so a later key rotation can tell versions apart.
const prefix = "v1:"

type Box struct {
	aead cipher.AEAD
}

// NewKey returns a fresh random key, base64-encoded for GNA_SECRET_KEY.
func NewKey() string {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic(err)
	}
	return base64.StdEncoding.EncodeToString(key)
}

// Open parses a base64 key of 32 bytes (AES-256-GCM).
func Open(encoded string) (*Box, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil || len(key) != 32 {
		return nil, errors.New("GNA_SECRET_KEY must be 32 bytes in base64 (run `gna key generate`)")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Box{aead: aead}, nil
}

func (*Box) String() string { return "secret.Box{redacted}" }

// Seal encrypts plaintext. The label (e.g. a row's id) is authenticated, so a sealed
// value copied to another row fails to open.
func (b *Box) Seal(label string, plaintext []byte) string {
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		panic(err)
	}
	sealed := b.aead.Seal(nonce, nonce, plaintext, []byte(label))
	return prefix + base64.StdEncoding.EncodeToString(sealed)
}

func (b *Box) Open(label, sealed string) ([]byte, error) {
	raw, ok := strings.CutPrefix(sealed, prefix)
	if !ok {
		return nil, errors.New("secret: unknown format")
	}
	data, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || len(data) < b.aead.NonceSize() {
		return nil, errors.New("secret: corrupt value")
	}
	n := b.aead.NonceSize()
	plain, err := b.aead.Open(nil, data[:n], data[n:], []byte(label))
	if err != nil {
		return nil, fmt.Errorf("secret: cannot decrypt %s (wrong GNA_SECRET_KEY?)", label)
	}
	return plain, nil
}
