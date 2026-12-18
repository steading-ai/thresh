// Package github acts as a GitHub App: it posts commit statuses
// (docs/webhooks.md, "Commit statuses") and mints tokens that read one
// repository's contents ("Private repositories"). It signs a JWT with the app's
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

	"github.com/steading-ai/thresh/internal/domain/secret"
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

var (
	_ status.Poster     = (*App)(nil)
	_ secret.RepoTokens = (*App)(nil)
)

// Load returns the app id names, with its private key, in PEM, read by
// get from the parameter key names, once, at a cold start.
func Load(ctx context.Context, id, key string, get func(context.Context, string) (string, error)) (*App, error) {
	pemText, err := get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("github: the app's private key: %w", err)
	}
	k, err := ParseKey(pemText)
	if err != nil {
		return nil, err
	}
	return &App{ID: id, Key: k}, nil
}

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

// errNotInstalled is a repository the app isn't installed on.
var errNotInstalled = errors.New("github: the app isn't installed")

// errMintRefused is GitHub refusing a token it will refuse again, such as
// one for a permission the app isn't granted.
var errMintRefused = errors.New("github: GitHub refused the token")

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
		if id, err = a.installation(ctx, jwt, repo); errors.Is(err, errNotInstalled) {
			return "", fmt.Errorf("%w: %w", err, status.ErrRefused)
		} else if err != nil {
			return "", err
		}
	}
	minted, err := a.mint(ctx, jwt, id, nil)
	if err != nil {
		a.forget(repo)
		return "", err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.installations == nil {
		a.installations, a.tokens = map[status.Repo]int64{}, map[int64]token{}
	}
	a.installations[repo] = id
	a.tokens[id] = minted
	return minted.value, nil
}

// ContentsToken implements secret.RepoTokens: a token of owner/name's
// installation narrowed to that one repository and to reading its
// contents, minted for each call and lasting GitHub's hour
// (https://docs.github.com/en/rest/apps/apps#create-an-installation-access-token-for-an-app).
func (a *App) ContentsToken(ctx context.Context, owner, name string) (string, error) {
	repo := status.Repo{Owner: owner, Name: name}
	jwt, err := a.jwt()
	if err != nil {
		return "", err
	}
	a.mu.Lock()
	id, known := a.installations[repo]
	a.mu.Unlock()
	if !known {
		if id, err = a.installation(ctx, jwt, repo); errors.Is(err, errNotInstalled) {
			return "", fmt.Errorf("%w: %w", err, secret.ErrUnavailable)
		} else if err != nil {
			return "", err
		}
	}
	narrow := map[string]any{"repositories": []string{name}, "permissions": map[string]string{"contents": "read"}}
	minted, err := a.mint(ctx, jwt, id, narrow)
	if err != nil {
		a.forget(repo)
		if errors.Is(err, errMintRefused) {
			return "", fmt.Errorf("%w: %w", err, secret.ErrUnavailable)
		}
		return "", err
	}
	return minted.value, nil
}

// installation looks up repo's installation's ID.
func (a *App) installation(ctx context.Context, jwt string, repo status.Repo) (int64, error) {
	path := fmt.Sprintf("/repos/%s/%s/installation", url.PathEscape(repo.Owner), url.PathEscape(repo.Name))
	code, _, out, err := a.do(ctx, http.MethodGet, path, "Bearer "+jwt, nil)
	if err != nil {
		return 0, err
	}
	switch code {
	case http.StatusOK:
	case http.StatusNotFound:
		return 0, fmt.Errorf("%w on %s/%s", errNotInstalled, repo.Owner, repo.Name)
	default:
		return 0, fmt.Errorf("github: the installation of %s/%s: HTTP %d", repo.Owner, repo.Name, code)
	}
	var inst struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(out, &inst); err != nil || inst.ID == 0 {
		return 0, fmt.Errorf("github: the installation of %s/%s has no ID", repo.Owner, repo.Name)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.installations == nil {
		a.installations, a.tokens = map[status.Repo]int64{}, map[int64]token{}
	}
	a.installations[repo] = inst.ID
	return inst.ID, nil
}

// mint mints a token of installation id, narrowed by narrow's
// repositories and permissions when it is set.
func (a *App) mint(ctx context.Context, jwt string, id int64, narrow map[string]any) (token, error) {
	var body []byte
	if narrow != nil {
		var err error
		if body, err = json.Marshal(narrow); err != nil {
			return token{}, err
		}
	}
	code, header, out, err := a.do(ctx, http.MethodPost, fmt.Sprintf("/app/installations/%d/access_tokens", id), "Bearer "+jwt, body)
	if err != nil {
		return token{}, err
	}
	if code != http.StatusCreated {
		err := fmt.Errorf("github: installation %d's token: HTTP %d", id, code)
		if (code == http.StatusForbidden || code == http.StatusNotFound || code == http.StatusUnprocessableEntity) && !rateLimited(header) {
			// Asked for what the installation doesn't grant, or for a
			// repository it doesn't hold: asking again won't change it.
			err = fmt.Errorf("%w: %w", err, errMintRefused)
		}
		return token{}, err
	}
	var minted struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(out, &minted); err != nil || minted.Token == "" {
		return token{}, fmt.Errorf("github: installation %d's token wasn't returned", id)
	}
	return token{value: minted.Token, expires: minted.ExpiresAt}, nil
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
