package webhook

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// Trigger is the build a delivery asks for, of every pipeline of one of
// Repositories.
type Trigger struct {
	// Repositories are the repository's URLs: clone, SSH, git and HTML.
	Repositories []string
	Commit       string
	Branch       string
	Message      string
	// Env is the build's environment: the variables Buildkite sets for a
	// webhook build (https://buildkite.com/docs/pipelines/configure/environment-variables).
	Env map[string]string
}

// repository is the part of a delivery's repository Parse reads.
type repository struct {
	FullName string `json:"full_name"`
	CloneURL string `json:"clone_url"`
	SSHURL   string `json:"ssh_url"`
	GitURL   string `json:"git_url"`
	HTMLURL  string `json:"html_url"`
}

func (r repository) urls() []string {
	var out []string
	for _, u := range []string{r.CloneURL, r.SSHURL, r.GitURL, r.HTMLURL} {
		if u != "" {
			out = append(out, u)
		}
	}
	return out
}

// push is the part of a push delivery Parse reads
// (https://docs.github.com/en/webhooks/webhook-events-and-payloads#push).
type push struct {
	Ref        string     `json:"ref"`
	After      string     `json:"after"`
	Deleted    bool       `json:"deleted"`
	Repository repository `json:"repository"`
	HeadCommit *struct {
		Message string `json:"message"`
	} `json:"head_commit"`
}

// pullRequest is the part of a pull_request delivery Parse reads
// (https://docs.github.com/en/webhooks/webhook-events-and-payloads#pull_request).
type pullRequest struct {
	Action      string     `json:"action"`
	Number      int        `json:"number"`
	Repository  repository `json:"repository"`
	PullRequest struct {
		Title string `json:"title"`
		Head  struct {
			SHA  string      `json:"sha"`
			Ref  string      `json:"ref"`
			Repo *repository `json:"repo"`
		} `json:"head"`
		Base struct {
			Ref string `json:"ref"`
		} `json:"base"`
	} `json:"pull_request"`
}

// Parse returns the build a delivery of event asks for, or false for one
// that asks for none: an event other than push and pull_request, a branch
// deleted, a tag pushed, a pull request's action other than opened,
// synchronize and reopened, or a pull request from a fork, which would run
// code its author controls with the pipeline's secrets.
func Parse(event string, body []byte) (Trigger, bool, error) {
	switch event {
	case "push":
		var p push
		if err := json.Unmarshal(body, &p); err != nil {
			return Trigger{}, false, fmt.Errorf("the push delivery isn't JSON: %w", err)
		}
		branch, ok := strings.CutPrefix(p.Ref, "refs/heads/")
		if !ok || p.Deleted || p.After == "" {
			return Trigger{}, false, nil
		}
		t := Trigger{
			Repositories: p.Repository.urls(), Commit: p.After, Branch: branch,
			Env: map[string]string{
				"BUILDKITE_SOURCE":                   "webhook",
				"BUILDKITE_PULL_REQUEST":             "false",
				"BUILDKITE_PULL_REQUEST_BASE_BRANCH": "",
				"BUILDKITE_PULL_REQUEST_REPO":        "",
			},
		}
		if p.HeadCommit != nil {
			t.Message = p.HeadCommit.Message
		}
		return t, true, nil
	case "pull_request":
		var p pullRequest
		if err := json.Unmarshal(body, &p); err != nil {
			return Trigger{}, false, fmt.Errorf("the pull_request delivery isn't JSON: %w", err)
		}
		switch p.Action {
		case "opened", "synchronize", "reopened":
		default:
			return Trigger{}, false, nil
		}
		head := p.PullRequest.Head
		if head.Repo == nil || head.Repo.FullName != p.Repository.FullName || head.SHA == "" {
			return Trigger{}, false, nil
		}
		return Trigger{
			Repositories: p.Repository.urls(), Commit: head.SHA, Branch: head.Ref, Message: p.PullRequest.Title,
			Env: map[string]string{
				"BUILDKITE_SOURCE":                   "webhook",
				"BUILDKITE_PULL_REQUEST":             strconv.Itoa(p.Number),
				"BUILDKITE_PULL_REQUEST_BASE_BRANCH": p.PullRequest.Base.Ref,
				"BUILDKITE_PULL_REQUEST_REPO":        head.Repo.CloneURL,
			},
		}, true, nil
	}
	return Trigger{}, false, nil
}

// SameRepository reports whether repo, a pipeline's repository, names the
// repository one of urls does, however each is written: HTTPS, SSH as a
// URL or as scp's user@host:path, or git, with or without ".git".
func SameRepository(repo string, urls ...string) bool {
	want := normal(repo)
	if want == "" {
		return false
	}
	for _, u := range urls {
		if normal(u) == want {
			return true
		}
	}
	return false
}

// normal is a repository URL as host/path, lower-cased, with no scheme,
// user, port, ".git" or trailing slash; empty when it names no repository.
func normal(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var host, path string
	if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
		host, path = u.Hostname(), u.Path
	} else if at, rest, ok := strings.Cut(raw, "@"); ok && !strings.Contains(at, "/") {
		// scp's user@host:path.
		h, p, ok := strings.Cut(rest, ":")
		if !ok {
			return ""
		}
		host, path = h, p
	} else {
		return ""
	}
	path = strings.TrimSuffix(strings.Trim(path, "/"), ".git")
	if host == "" || path == "" {
		return ""
	}
	return strings.ToLower(host + "/" + path)
}
