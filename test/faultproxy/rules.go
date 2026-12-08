package main

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
)

// The actions a rule takes on a request it matches.
const (
	// DropRequest closes the client's connection without forwarding the
	// request, so the server never sees it.
	DropRequest = "drop-request"
	// DropResponse forwards the request and closes the client's connection
	// instead of answering, so the server acted and the client sees an
	// error. With copies, it then sends that many copies of the request,
	// one after another, as the client's retries would be, before it hangs
	// up.
	DropResponse = "drop-response"
	// Delay waits for the rule's delay, then forwards the request.
	Delay = "delay"
	// Duplicate forwards the request and the rule's copies of it at once,
	// and answers with the first's answer.
	Duplicate = "duplicate"
	// Status answers with the rule's status without forwarding.
	Status = "status"
)

// Actions are the actions a rule may take.
func Actions() []string { return []string{DropRequest, DropResponse, Delay, Duplicate, Status} }

// Rules is a rules file: the seed of the random source that decides each
// probabilistic rule, and the rules, which a request is matched against
// in order.
type Rules struct {
	Seed  uint64 `yaml:"seed"`
	Rules []Rule `yaml:"rules"`
}

// Rule is one fault: the requests it matches, and what it does to them.
type Rule struct {
	// Name names the rule in the hits it records.
	Name string `yaml:"name"`
	// Method matches the request's method; empty matches any.
	Method string `yaml:"method"`
	// Path is a regular expression the request's path must match.
	Path string `yaml:"path"`
	// Action is one of Actions().
	Action string `yaml:"action"`
	// Times is how many requests the rule acts on at most; 0 is no limit.
	Times int `yaml:"times"`
	// Probability is the chance the rule acts on a request it matches,
	// drawn from the seeded source; 0 means 1.
	Probability float64 `yaml:"probability"`
	// Delay is Delay's wait.
	Delay time.Duration `yaml:"delay"`
	// Status is Status's answer.
	Status int `yaml:"status"`
	// Copies is how many copies Duplicate sends besides the request, or
	// DropResponse sends after it.
	Copies int `yaml:"copies"`
}

// Parse reads and checks a rules file, refusing a field it doesn't define.
func Parse(data []byte) (Rules, error) {
	var r Rules
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&r); err != nil {
		return Rules{}, err
	}
	var errs []error
	for i, rule := range r.Rules {
		if err := rule.check(); err != nil {
			errs = append(errs, fmt.Errorf("rule %d (%s): %w", i, rule.Name, err))
		}
	}
	return r, errors.Join(errs...)
}

func (r Rule) check() error {
	var errs []error
	if r.Name == "" {
		errs = append(errs, errors.New("has no name"))
	}
	if _, err := regexp.Compile(r.Path); err != nil || r.Path == "" {
		errs = append(errs, fmt.Errorf("path %q isn't a regular expression", r.Path))
	}
	if !slices.Contains(Actions(), r.Action) {
		errs = append(errs, fmt.Errorf("action %q isn't one of %v", r.Action, Actions()))
	}
	if r.Copies < 0 {
		errs = append(errs, fmt.Errorf("copies %d is negative", r.Copies))
	}
	if r.Times < 0 {
		errs = append(errs, fmt.Errorf("times %d is negative", r.Times))
	}
	if r.Probability < 0 || r.Probability > 1 {
		errs = append(errs, fmt.Errorf("probability %v isn't between 0 and 1", r.Probability))
	}
	switch r.Action {
	case Delay:
		if r.Delay <= 0 {
			errs = append(errs, errors.New("delays by nothing"))
		}
	case Status:
		if r.Status < 400 || r.Status > 599 {
			errs = append(errs, fmt.Errorf("status %d isn't an error", r.Status))
		}
	case Duplicate:
		if r.Copies < 1 {
			errs = append(errs, errors.New("sends no copy"))
		}
	}
	return errors.Join(errs...)
}

// faults decides which rule, if any, acts on each request. It is safe for
// concurrent use.
type faults struct {
	mu    sync.Mutex
	rules []compiled
	rng   *rand.Rand
}

type compiled struct {
	Rule
	path  *regexp.Regexp
	fired int
}

// newFaults compiles r, which Parse has checked.
func newFaults(r Rules) *faults {
	f := &faults{rng: rand.New(rand.NewPCG(r.Seed, r.Seed))}
	for _, rule := range r.Rules {
		f.rules = append(f.rules, compiled{Rule: rule, path: regexp.MustCompile(rule.Path)})
	}
	return f
}

// decide returns the first rule, in order, that matches the request, has
// requests left to act on and, when it is probabilistic, wins its draw. A
// draw is made only for a request the rule matches, so a seed gives the
// same draws in the same order; which request gets which draw follows the
// order requests arrive in.
func (f *faults) decide(method, path string) (Rule, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.rules {
		r := &f.rules[i]
		if (r.Method != "" && r.Method != method) || !r.path.MatchString(path) || (r.Times > 0 && r.fired >= r.Times) {
			continue
		}
		if r.Probability > 0 && r.Probability < 1 && f.rng.Float64() >= r.Probability {
			continue
		}
		r.fired++
		return r.Rule, true
	}
	return Rule{}, false
}
