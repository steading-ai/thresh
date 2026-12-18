// Package githubtest is a local stand-in for the parts of GitHub's REST API
// the github adapter calls: a repository's installation, an installation's
// access token, narrowed or not, and commit statuses. It checks the app's
// JWT against the app's public key and each status against a token it
// minted, and records what each token was narrowed to.
package githubtest

import (
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"
)

// Posted is one commit status the stand-in accepted.
type Posted struct {
	Repo, SHA, State, Description, Context string
}

// Grant is what one minted token may do: its installation, and the
// repositories and permissions the request narrowed it to, none for an
// installation's whole grant.
type Grant struct {
	Token        string
	Installation int64
	Repositories []string
	Permissions  map[string]string
}

// Server is the stand-in.
type Server struct {
	*httptest.Server

	// AppID and Key are the app whose JWTs are accepted.
	AppID string
	Key   *rsa.PublicKey
	// Installations maps "owner/name" to its installation's ID; a
	// repository missing from it has no installation.
	Installations map[string]int64
	// TokenTTL is how long a minted token lasts; an hour when zero, as
	// GitHub's do.
	TokenTTL time.Duration

	mu       sync.Mutex
	tokens   map[string]int64
	minted   int
	grants   []Grant
	statuses []Posted
	// Fail answers every status with this code when non-zero.
	Fail int
	// FailMint answers every token's mint with this code when non-zero.
	FailMint int
	// Hang holds every request until the client gives up, when set.
	Hang bool
	// FailHeader is sent with Fail's answers.
	FailHeader http.Header
}

// New starts a stand-in for the app.
func New(appID string, key *rsa.PublicKey, installations map[string]int64) *Server {
	s := &Server{AppID: appID, Key: key, Installations: installations, tokens: map[string]int64{}}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// Statuses are the statuses accepted so far.
func (s *Server) Statuses() []Posted {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Posted(nil), s.statuses...)
}

// Minted is how many installation tokens were minted.
func (s *Server) Minted() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.minted
}

// Grants are the tokens minted so far, with what each may do.
func (s *Server) Grants() []Grant {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Grant(nil), s.grants...)
}

// Revoke forgets every minted token, as GitHub does when an installation
// is suspended or its token revoked.
func (s *Server) Revoke() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens = map[string]int64{}
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	hang := s.Hang
	s.mu.Unlock()
	if hang {
		<-r.Context().Done()
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	switch {
	case r.Method == http.MethodGet && len(parts) == 4 && parts[0] == "repos" && parts[3] == "installation":
		if !s.appAuthorized(r) {
			http.Error(w, "bad JWT", http.StatusUnauthorized)
			return
		}
		id, ok := s.Installations[parts[1]+"/"+parts[2]]
		if !ok {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"id": id})
	case r.Method == http.MethodPost && len(parts) == 4 && parts[0] == "app" && parts[1] == "installations" && parts[3] == "access_tokens":
		if !s.appAuthorized(r) {
			http.Error(w, "bad JWT", http.StatusUnauthorized)
			return
		}
		var id int64
		if _, err := fmt.Sscan(parts[2], &id); err != nil {
			http.NotFound(w, r)
			return
		}
		s.mu.Lock()
		failMint, header := s.FailMint, s.FailHeader
		s.mu.Unlock()
		if failMint != 0 {
			for k, v := range header {
				w.Header()[k] = v
			}
			http.Error(w, "refused by the stand-in", failMint)
			return
		}
		var narrow struct {
			Repositories []string          `json:"repositories"`
			Permissions  map[string]string `json:"permissions"`
		}
		if r.ContentLength != 0 {
			if err := json.NewDecoder(r.Body).Decode(&narrow); err != nil {
				http.Error(w, err.Error(), http.StatusUnprocessableEntity)
				return
			}
		}
		ttl := s.TokenTTL
		if ttl == 0 {
			ttl = time.Hour
		}
		s.mu.Lock()
		s.minted++
		tok := fmt.Sprintf("ghs_%d_%d", id, s.minted)
		s.tokens[tok] = id
		s.grants = append(s.grants, Grant{Token: tok, Installation: id, Repositories: narrow.Repositories, Permissions: narrow.Permissions})
		s.mu.Unlock()
		writeJSON(w, http.StatusCreated, map[string]any{"token": tok, "expires_at": time.Now().Add(ttl).UTC().Format(time.RFC3339)})
	case r.Method == http.MethodPost && len(parts) == 5 && parts[0] == "repos" && parts[3] == "statuses":
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "token ")
		s.mu.Lock()
		_, valid := s.tokens[tok]
		fail := s.Fail
		s.mu.Unlock()
		if !ok || !valid {
			http.Error(w, "bad credentials", http.StatusUnauthorized)
			return
		}
		if fail != 0 {
			for k, v := range s.FailHeader {
				w.Header()[k] = v
			}
			http.Error(w, "failing", fail)
			return
		}
		var body struct{ State, Description, Context string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			return
		}
		s.mu.Lock()
		s.statuses = append(s.statuses, Posted{Repo: parts[1] + "/" + parts[2], SHA: parts[4], State: body.State, Description: body.Description, Context: body.Context})
		s.mu.Unlock()
		writeJSON(w, http.StatusCreated, map[string]any{"state": body.State})
	default:
		http.NotFound(w, r)
	}
}

// appAuthorized checks the request's JWT: RS256 under the app's key, issued
// by the app, and unexpired.
func (s *Server) appAuthorized(r *http.Request) bool {
	jwt, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return false
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if rsa.VerifyPKCS1v15(s.Key, crypto.SHA256, sum[:], sig) != nil {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var claims struct {
		Iss string `json:"iss"`
		Exp int64  `json:"exp"`
	}
	if json.Unmarshal(raw, &claims) != nil {
		return false
	}
	return claims.Iss == s.AppID && time.Unix(claims.Exp, 0).After(time.Now())
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
