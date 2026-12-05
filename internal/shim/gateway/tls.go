package gateway

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// The files of a TLS directory. TrustDir holds only the CA's certificate,
// so an environment can mount it without the key; the key is under
// PrivateDir.
const (
	TrustDir   = "trust"
	PrivateDir = "private"
	CAFile     = "ca.pem"
	CAKeyFile  = "ca-key.pem"
)

// caLifetime is how long the stack's CA lasts: as long as a stack is kept.
const caLifetime = 10 * 365 * 24 * time.Hour

// LoadTLS returns the server configuration of a certificate for names,
// issued by the CA in dir, which it makes first when dir has none. The
// local stack's environments trust that CA, so they reach the gateway over
// HTTPS as the AWS SDKs require of a container credential endpoint that
// isn't on a loopback address (docs/local-limitations.md).
func LoadTLS(dir string, names []string, now time.Time) (*tls.Config, error) {
	if len(names) == 0 {
		return nil, errors.New("gateway: TLS needs at least one name")
	}
	ca, key, err := loadCA(dir)
	if errors.Is(err, errNoCA) {
		ca, key, err = makeCA(dir, now)
	}
	if err != nil {
		return nil, err
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial(),
		Subject:      pkix.Name{CommonName: names[0]},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(caLifetime / 10),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, n := range names {
		if ip := net.ParseIP(n); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, n)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &leafKey.PublicKey, key)
	if err != nil {
		return nil, fmt.Errorf("gateway: issue the TLS certificate: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der, ca.Raw}, PrivateKey: leafKey}},
	}, nil
}

// errNoCA means dir holds no CA certificate, so a new CA may be made.
var errNoCA = errors.New("gateway: no CA")

// loadCA reads the CA in dir. A certificate without its key is an error,
// not errNoCA: making a new CA would replace the one environments trust.
func loadCA(dir string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	certPEM, err := os.ReadFile(filepath.Join(dir, TrustDir, CAFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, errNoCA
	}
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err := os.ReadFile(filepath.Join(dir, PrivateDir, CAKeyFile))
	if err != nil {
		return nil, nil, fmt.Errorf("gateway: the CA in %s has no key: %w", dir, err)
	}
	cb, _ := pem.Decode(certPEM)
	kb, _ := pem.Decode(keyPEM)
	if cb == nil || kb == nil {
		return nil, nil, fmt.Errorf("gateway: the CA in %s isn't PEM", dir)
	}
	ca, err := x509.ParseCertificate(cb.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("gateway: the CA in %s: %w", dir, err)
	}
	key, err := x509.ParseECPrivateKey(kb.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("gateway: the CA key in %s: %w", dir, err)
	}
	return ca, key, nil
}

// makeCA makes a CA in dir, writing its key before its certificate, so a
// certificate is never there without its key.
func makeCA(dir string, now time.Time) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial(),
		Subject:               pkix.Name{CommonName: "Thresh local stack CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(caLifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	if err := writePEM(filepath.Join(dir, PrivateDir), CAKeyFile, 0o700, 0o600, "EC PRIVATE KEY", keyDER); err != nil {
		return nil, nil, err
	}
	if err := writePEM(filepath.Join(dir, TrustDir), CAFile, 0o755, 0o644, "CERTIFICATE", der); err != nil {
		return nil, nil, err
	}
	return ca, key, nil
}

func writePEM(dir, name string, dirMode, mode os.FileMode, kind string, der []byte) error {
	if err := os.MkdirAll(dir, dirMode); err != nil {
		return err
	}
	tmp := filepath.Join(dir, "."+name+".tmp")
	if err := os.WriteFile(tmp, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), mode); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, name))
}

func serial() *big.Int {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		panic(err)
	}
	return n
}
