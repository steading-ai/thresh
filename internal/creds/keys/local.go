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

// Local is a file of P-256 keys, so each local stack signs with keys of
// its own (docs/security.md "Keys"). The first key in the file signs; the
// rest are earlier keys a rotation kept, published so the tokens they
// signed still verify.
type Local struct {
	keys []localKey
}

type localKey struct {
	id  string
	key *ecdsa.PrivateKey
}

// OpenLocal reads the keys at path, generating one, readable by its owner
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
	var held []*ecdsa.PrivateKey
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			break
		}
		if block.Type != "PRIVATE KEY" {
			return nil, fmt.Errorf("keys: %s holds a %s block, not a PKCS #8 private key", path, block.Type)
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("keys: parse %s: %w", path, err)
		}
		key, ok := parsed.(*ecdsa.PrivateKey)
		if !ok || key.Curve != elliptic.P256() {
			return nil, fmt.Errorf("keys: %s holds a key that isn't P-256", path)
		}
		held = append(held, key)
	}
	if len(held) == 0 {
		return nil, fmt.Errorf("keys: %s holds no PKCS #8 private key", path)
	}
	return newLocal(held)
}

// RotateLocal adds a new key to the file at path, first, so it signs from
// the next OpenLocal on, and keeps the keys it held after it. A process
// that opened the file before keeps signing with the key it read.
func RotateLocal(path string) (*Local, error) {
	was, err := OpenLocal(path)
	if err != nil {
		return nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("keys: generate: %w", err)
	}
	held := []*ecdsa.PrivateKey{key}
	for _, k := range was.keys {
		held = append(held, k.key)
	}
	tmp, err := write(path, held)
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(tmp) }()
	if err := os.Rename(tmp, path); err != nil {
		return nil, fmt.Errorf("keys: %w", err)
	}
	return newLocal(held)
}

func generate(path string) (*Local, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("keys: generate: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("keys: %w", err)
	}
	tmp, err := write(path, []*ecdsa.PrivateKey{key})
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(tmp) }()
	// Link the complete file into place: the link fails if the path
	// exists, so when two processes start on one volume the second reads
	// the first's key.
	err = os.Link(tmp, path)
	switch {
	case errors.Is(err, fs.ErrExist):
		return OpenLocal(path)
	case err != nil:
		return nil, fmt.Errorf("keys: %w", err)
	}
	return newLocal([]*ecdsa.PrivateKey{key})
}

// write writes held to a new file, readable by its owner only, beside
// path, and returns its name.
func write(path string, held []*ecdsa.PrivateKey) (string, error) {
	f, err := os.CreateTemp(filepath.Dir(path), ".signing-*.pem")
	if err != nil {
		return "", fmt.Errorf("keys: %w", err)
	}
	for _, key := range held {
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err == nil {
			err = pem.Encode(f, &pem.Block{Type: "PRIVATE KEY", Bytes: der})
		}
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
			return "", fmt.Errorf("keys: write %s: %w", f.Name(), err)
		}
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(f.Name())
		return "", fmt.Errorf("keys: write %s: %w", f.Name(), err)
	}
	return f.Name(), nil
}

func newLocal(held []*ecdsa.PrivateKey) (*Local, error) {
	l := &Local{}
	for _, key := range held {
		id, err := Thumbprint(&key.PublicKey)
		if err != nil {
			return nil, err
		}
		l.keys = append(l.keys, localKey{id: id, key: key})
	}
	return l, nil
}

// ID is the signing key's ID, its RFC 7638 thumbprint.
func (l *Local) ID() string { return l.keys[0].id }

// Sign implements Keys, with any key the file holds.
func (l *Local) Sign(_ context.Context, keyID string, payload []byte) ([]byte, error) {
	for _, k := range l.keys {
		if k.id != keyID {
			continue
		}
		sum := sha256.Sum256(payload)
		r, s, err := ecdsa.Sign(rand.Reader, k.key, sum[:])
		if err != nil {
			return nil, fmt.Errorf("keys: sign: %w", err)
		}
		return Raw(r, s), nil
	}
	return nil, fmt.Errorf("%w: %s", ErrUnknownKey, keyID)
}

// PublicKeys implements Keys: every key the file holds.
func (l *Local) PublicKeys(context.Context) ([]PublicKey, error) {
	out := make([]PublicKey, len(l.keys))
	for i, k := range l.keys {
		out[i] = PublicKey{ID: k.id, Key: &k.key.PublicKey}
	}
	return out, nil
}
