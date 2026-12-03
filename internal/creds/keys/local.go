package keys

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// Local is a P-256 key kept in a file, so each local stack signs with a
// key of its own (docs/security.md "Keys").
type Local struct {
	id  string
	key *ecdsa.PrivateKey
}

// OpenLocal reads the key at path, generating it, readable by its owner
// only, when the file doesn't exist. It refuses a key file that anyone
// but its owner may read.
func OpenLocal(path string) (*Local, error) {
	info, err := os.Stat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return generate(path)
	case err != nil:
		return nil, fmt.Errorf("keys: %w", err)
	case info.Mode().Perm()&0o077 != 0:
		return nil, fmt.Errorf("keys: %s is readable by others (mode %v)", path, info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("keys: read %s: %w", path, err)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "PRIVATE KEY" {
		return nil, fmt.Errorf("keys: %s holds no PKCS #8 private key", path)
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("keys: parse %s: %w", path, err)
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok || key.Curve != elliptic.P256() {
		return nil, fmt.Errorf("keys: %s isn't a P-256 key", path)
	}
	return newLocal(key)
}

func generate(path string) (*Local, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("keys: generate: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("keys: encode: %w", err)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("keys: %w", err)
	}
	// Write the whole key to a temporary file, then link it into place:
	// the link fails if the path exists, so when two processes start on
	// one volume the second reads the first's complete key.
	f, err := os.CreateTemp(dir, ".signing-*.pem")
	if err != nil {
		return nil, fmt.Errorf("keys: %w", err)
	}
	defer func() { _ = os.Remove(f.Name()) }()
	if err := pem.Encode(f, &pem.Block{Type: "PRIVATE KEY", Bytes: der}); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("keys: write %s: %w", f.Name(), err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("keys: write %s: %w", f.Name(), err)
	}
	err = os.Link(f.Name(), path)
	switch {
	case errors.Is(err, fs.ErrExist):
		return OpenLocal(path)
	case err != nil:
		return nil, fmt.Errorf("keys: %w", err)
	}
	return newLocal(key)
}

func newLocal(key *ecdsa.PrivateKey) (*Local, error) {
	id, err := Thumbprint(&key.PublicKey)
	if err != nil {
		return nil, err
	}
	return &Local{id: id, key: key}, nil
}

// ID is the key's ID, its RFC 7638 thumbprint.
func (l *Local) ID() string { return l.id }

// Sign implements Keys.
func (l *Local) Sign(_ context.Context, keyID string, payload []byte) ([]byte, error) {
	if keyID != l.id {
		return nil, fmt.Errorf("%w: %s", ErrUnknownKey, keyID)
	}
	sum := sha256.Sum256(payload)
	r, s, err := ecdsa.Sign(rand.Reader, l.key, sum[:])
	if err != nil {
		return nil, fmt.Errorf("keys: sign: %w", err)
	}
	return Raw(r, s), nil
}

// PublicKeys implements Keys.
func (l *Local) PublicKeys(context.Context) ([]PublicKey, error) {
	return []PublicKey{{ID: l.id, Key: &l.key.PublicKey}}, nil
}
