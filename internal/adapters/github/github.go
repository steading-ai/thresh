// Package github posts commit statuses to GitHub as a GitHub App
// (docs/webhooks.md, "Commit statuses"): it signs a JWT with the app's
// private key, exchanges it for an installation token of the repository's
// installation, and keeps that token until shortly before it expires
// (https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/authenticating-as-a-github-app-installation).
package github

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/steading-ai/thresh/internal/domain/status"
)

// API is GitHub's REST API.
const API = "https://api.github.com"

// apiVersion is the REST API version every request names
// (https://docs.github.com/en/rest/about-the-rest-api/api-versions).
const apiVersion = "2022-11-28"

// renew is how long before its expiry an installation token is replaced.
const renew = 5 * time.Minute

// Timeout bounds each request to GitHub, response body included, unless
// App.Timeout says otherwise. The reactor handles a batch's records one
// after another, so a GitHub that hangs would otherwise hold up every
// build on the shard.
const Timeout = 5 * time.Second

// App posts as a GitHub App.
type App struct {
	// ID is the app's ID, the JWT's issuer.
	ID  string
	Key *rsa.PrivateKey
	// BaseURL is the REST API's; API when empty.
	BaseURL string
	HTTP    *http.Client
	Now     func() time.Time
	// Timeout bounds each request; Timeout when zero.
	Timeout time.Duration

	mu sync.Mutex
	// installations holds each repository's installation ID, and tokens
	// each installation's token.
	installations map[status.Repo]int64
	tokens        map[int64]token
}

type token struct {
	value   string
	expires time.Time
}

var _ status.Poster = (*App)(nil)

// ParseKey reads a GitHub App's private key, the PEM GitHub issues
// (PKCS #1) or PKCS #8.
func ParseKey(pemText string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(pemText))
	if block == nil {
		return nil, errors.New("github: the app's private key isn't PEM")
	}
	if k, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("github: the app's private key is neither PKCS #1 nor PKCS #8")
	}
	rk, ok := k.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("github: the app's private key isn't RSA")
	}
	return rk, nil
}

// CreateStatus implements status.Poster
// (https://docs.github.com/en/rest/commits/statuses#create-a-commit-status).
func (a *App) CreateStatus(ctx context.Context, repo status.Repo, sha string, s status.Status) error {
	tok, err := a.installationToken(ctx, repo)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]string{"state": s.State, "description": s.Description, "context": s.Context})
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/repos/%s/%s/statuses/%s", url.PathEscape(repo.Owner), url.PathEscape(repo.Name), url.PathEscape(sha))
	code, header, _, err := a.do(ctx, http.MethodPost, path, "token "+tok, body)
	if err != nil {
		return err
	}
	switch code {
	case http.StatusCreated:
		return nil
	case http.StatusUnauthorized:
		a.forget(repo)
	case http.StatusForbidden, http.StatusNotFound, http.StatusUnprocessableEntity:
		if rateLimited(header) {
			break
		}
		// No permission on the repository, a commit it doesn't have, or
		// the commit's statuses at their limit.
		return fmt.Errorf("github: status of %s/%s@%s: HTTP %d: %w", repo.Owner, repo.Name, sha, code, status.ErrRefused)
	}
	return fmt.Errorf("github: status of %s/%s@%s: HTTP %d", repo.Owner, repo.Name, sha, code)
}

// installationToken returns a token of repo's installation, minting one
// when it has none that lasts past renew.
func (a *App) installationToken(ctx context.Context, repo status.Repo) (string, error) {
	a.mu.Lock()
	id, known := a.installations[repo]
	t, fresh := a.tokens[id]
	a.mu.Unlock()
	if known && fresh && a.now().Add(renew).Before(t.expires) {
		return t.value, nil
	}
	jwt, err := a.jwt()
	if err != nil {
		return "", err
	}
	if !known {
		path := fmt.Sprintf("/repos/%s/%s/installation", url.PathEscape(repo.Owner), url.PathEscape(repo.Name))
		code, _, out, err := a.do(ctx, http.MethodGet, path, "Bearer "+jwt, nil)
		if err != nil {
			return "", err
		}
		switch code {
		case http.StatusOK:
		case http.StatusNotFound:
			return "", fmt.Errorf("github: the app isn't installed on %s/%s: %w", repo.Owner, repo.Name, status.ErrRefused)
		default:
			return "", fmt.Errorf("github: the installation of %s/%s: HTTP %d", repo.Owner, repo.Name, code)
		}
		var inst struct {
			ID int64 `json:"id"`
		}
		if err := json.Unmarshal(out, &inst); err != nil || inst.ID == 0 {
			return "", fmt.Errorf("github: the installation of %s/%s has no ID", repo.Owner, repo.Name)
		}
		id = inst.ID
	}
	code, _, out, err := a.do(ctx, http.MethodPost, fmt.Sprintf("/app/installations/%d/access_tokens", id), "Bearer "+jwt, nil)
	if err != nil {
		return "", err
	}
	if code != http.StatusCreated {
		a.forget(repo)
		return "", fmt.Errorf("github: installation %d's token: HTTP %d", id, code)
	}
	var minted struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(out, &minted); err != nil || minted.Token == "" {
		return "", fmt.Errorf("github: installation %d's token wasn't returned", id)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.installations == nil {
		a.installations, a.tokens = map[status.Repo]int64{}, map[int64]token{}
	}
	a.installations[repo] = id
	a.tokens[id] = token{value: minted.Token, expires: minted.ExpiresAt}
	return minted.Token, nil
}

// forget drops repo's installation and its token, so the next post looks
// them up again, as after the app is reinstalled.
func (a *App) forget(repo status.Repo) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if id, ok := a.installations[repo]; ok {
		delete(a.tokens, id)
		delete(a.installations, repo)
	}
}

// jwt is the app's JWT: RS256, issued a minute ago to allow for clock
// drift, expiring in nine minutes, under GitHub's ten
// (https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-a-json-web-token-jwt-for-a-github-app).
func (a *App) jwt() (string, error) {
	if a.Key == nil || a.ID == "" {
		return "", errors.New("github: the app has no ID or private key")
	}
	now := a.now()
	enc := base64.RawURLEncoding
	header := enc.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims, err := json.Marshal(map[string]any{"iat": now.Add(-time.Minute).Unix(), "exp": now.Add(9 * time.Minute).Unix(), "iss": a.ID})
	if err != nil {
		return "", err
	}
	signing := header + "." + enc.EncodeToString(claims)
	sum := sha256.Sum256([]byte(signing))
	sig, err := rsa.SignPKCS1v15(rand.Reader, a.Key, crypto.SHA256, sum[:])
	if err != nil {
		return "", fmt.Errorf("github: signing the app's JWT: %w", err)
	}
	return signing + "." + enc.EncodeToString(sig), nil
}

// do sends a request and returns its status, its headers and at most 1 MiB
// of its body.
func (a *App) do(ctx context.Context, method, path, auth string, body []byte) (int, http.Header, []byte, error) {
	timeout := a.Timeout
	if timeout <= 0 {
		timeout = Timeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	base := strings.TrimSuffix(a.BaseURL, "/")
	if base == "" {
		base = API
	}
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, r)
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Authorization", auth)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", apiVersion)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := a.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("github: %s %s: %w", method, path, err)
	}
	defer func() { _ = res.Body.Close() }()
	out, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	return res.StatusCode, res.Header, out, err
}

func (a *App) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

// rateLimited reports whether a response is GitHub's rate limit, which
// it answers with 403 as well as 429, and which a later retry passes
// (https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#exceeding-the-rate-limit).
func rateLimited(h http.Header) bool {
	return h.Get("Retry-After") != "" || h.Get("X-RateLimit-Remaining") == "0"
}
