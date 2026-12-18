package defs

// Key describes a symmetric KMS key, named by an alias.
type Key struct {
	// Name is the alias's name, without the "alias/" prefix.
	Name string
	// Spec is the key spec, such as HMAC_256.
	Spec string
	// Usage is the key usage, such as GENERATE_VERIFY_MAC.
	Usage string
}

// Alias is the key's alias, as a KMS key ID may name it.
func (k Key) Alias() string { return "alias/" + k.Name }

// RequestHash is the HMAC key the API derives its idempotency request-hash
// key from, so a receipt's hash of a request confirms no guess of a secret
// it carries to a reader of the table (docs/security.md, "Secrets").
var RequestHash = Key{Name: "thresh-request-hash", Spec: "HMAC_256", Usage: "GENERATE_VERIFY_MAC"}

// Keys are every KMS key the local stack creates and the module declares.
var Keys = []Key{RequestHash}
