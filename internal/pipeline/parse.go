package pipeline

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	bkpipeline "github.com/buildkite/go-pipeline"
	"github.com/buildkite/go-pipeline/ordered"
	"github.com/buildkite/go-pipeline/warning"
	"go.yaml.in/yaml/v3"
)

// Parse reads one pipeline document, YAML or JSON, into the model. It
// reports every attribute of the wrong shape as an Error with its path,
// and returns them together as Errors. A string step that isn't wait,
// block or input is a command step running that string. The document is
// a mapping with steps, or the legacy list of steps; an empty document,
// a mapping without steps, and more than one document are refused.
func Parse(r io.Reader) (*Pipeline, error) {
	src, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	if err := document(src); err != nil {
		return nil, err
	}
	bp, err := bkpipeline.Parse(bytes.NewReader(src))
	if err != nil && warning.As(err) == nil {
		return nil, Errors{{Message: err.Error()}}
	}
	var errs Errors
	p := &Pipeline{Steps: []*Step{}}
	if bp.Env != nil {
		p.Env = bp.Env.ToMap()
	}
	p.Raw = rawMap(bp.RemainingFields)
	for name, v := range map[string]any{"secrets": bp.Secrets, "checkout": bp.Checkout} {
		if !isNil(v) {
			if p.Raw == nil {
				p.Raw = map[string]any{}
			}
			p.Raw[name] = viaJSON(v)
		}
	}
	if v, ok := p.Raw["agents"]; ok && v != nil {
		agents(&errs, "agents", v)
	}
	for i, s := range bp.Steps {
		if st := convert(&errs, index("steps", i), s, false); st != nil {
			p.Steps = append(p.Steps, st)
		}
	}
	if len(errs) > 0 {
		return nil, errs
	}
	return p, nil
}

// document refuses src unless it is exactly one YAML document holding a
// list, or a mapping with steps.
func document(src []byte) error {
	dec := yaml.NewDecoder(bytes.NewReader(src))
	var docs []*yaml.Node
	for {
		n := new(yaml.Node)
		err := dec.Decode(n)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return Errors{{Message: err.Error()}}
		}
		docs = append(docs, n)
	}
	switch {
	case len(docs) == 0:
		return Errors{{Message: "the pipeline is empty"}}
	case len(docs) > 1:
		return Errors{{Message: fmt.Sprintf("the upload holds %d YAML documents; a pipeline is one", len(docs))}}
	}
	root := docs[0]
	if root.Kind == yaml.DocumentNode && len(root.Content) == 1 {
		root = root.Content[0]
	}
	if root.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value == "steps" {
			return nil
		}
	}
	return Errors{{Path: "steps", Message: "is missing; a pipeline needs steps"}}
}

// convert turns one go-pipeline step into a Step, or reports why it can't.
func convert(errs *Errors, path string, s bkpipeline.Step, inGroup bool) *Step {
	switch s := s.(type) {
	case *bkpipeline.CommandStep:
		st := &Step{Kind: KindCommand, Key: s.Key, Label: s.Label, ArtifactPaths: s.ArtifactPaths}
		st.Command = &Command{Command: s.Command}
		if s.Signature != nil {
			st.Command.Signature = &Signature{Algorithm: s.Signature.Algorithm, SignedFields: s.Signature.SignedFields, Value: s.Signature.Value}
		}
		if len(s.Plugins) > 0 {
			st.Plugins, _ = viaJSON(s.Plugins).([]any)
		}
		if len(s.Env) > 0 {
			st.Env = s.Env
		}
		m := plainMap(s.RemainingFields)
		if one, ok := s.RemainingFields["plugin"]; ok {
			// The documented singular form of plugins.
			delete(m, "plugin")
			var ps bkpipeline.Plugins
			if err := ordered.Unmarshal(one, &ps); err != nil {
				errs.add(field(path, "plugin"), "%v", err)
			} else if more, ok := viaJSON(ps).([]any); ok {
				st.Plugins = append(st.Plugins, more...)
			}
		}
		for name, v := range map[string]any{"cache": s.Cache, "checkout": s.Checkout, "secrets": s.Secrets} {
			if !isNil(v) {
				m[name] = viaJSON(v)
			}
		}
		if !s.Matrix.IsEmpty() {
			st.Matrix = matrix(errs, field(path, "matrix"), s.Matrix)
		}
		delete(m, "type")
		common(errs, path, st, m)
		return st

	case *bkpipeline.WaitStep:
		st := &Step{Kind: KindWait, Wait: &Wait{}}
		if s.Scalar != "" {
			return st
		}
		m := plainMap(s.Contents)
		for _, name := range []string{"wait", "waiter", "type"} {
			delete(m, name)
		}
		st.Wait.ContinueOnFailure = takeBool(errs, path, m, "continue_on_failure")
		common(errs, path, st, m)
		return st

	case *bkpipeline.InputStep:
		st := &Step{Kind: KindBlock, Input: &Input{}}
		if s.Scalar != "" {
			if s.Scalar == "input" {
				st.Kind = KindInput
			}
			return st
		}
		m := plainMap(s.Contents)
		for _, name := range []string{"type", "block", "manual", "input"} {
			v, ok := m[name]
			if !ok {
				continue
			}
			delete(m, name)
			if name == "type" {
				if v == "input" {
					st.Kind = KindInput
				}
				continue
			}
			if name == "input" {
				st.Kind = KindInput
			}
			if v != nil {
				st.Label = str(errs, field(path, name), v)
			}
		}
		st.Input.Prompt = takeString(errs, path, m, "prompt")
		if v, ok := take(m, "fields"); ok && v != nil {
			st.Input.Fields = list(errs, field(path, "fields"), v)
		}
		st.Input.BlockedState = takeString(errs, path, m, "blocked_state")
		if st.Input.BlockedState != "" && !slices.Contains(blockedStates, st.Input.BlockedState) {
			errs.add(field(path, "blocked_state"), "is %q, want one of %s", st.Input.BlockedState, strings.Join(blockedStates, ", "))
		}
		st.Input.AllowedTeams = takeStrings(errs, path, m, "allowed_teams")
		common(errs, path, st, m)
		return st

	case *bkpipeline.TriggerStep:
		st := &Step{Kind: KindTrigger, Trigger: &Trigger{}}
		m := plainMap(s.Contents)
		delete(m, "type")
		st.Trigger.Pipeline = takeString(errs, path, m, "trigger")
		if st.Trigger.Pipeline == "" {
			errs.add(field(path, "trigger"), "names no pipeline")
		}
		st.Trigger.Async = takeBool(errs, path, m, "async")
		if v, ok := take(m, "build"); ok && v != nil {
			b, ok := v.(map[string]any)
			if !ok {
				errs.add(field(path, "build"), "is %s, want a map", describe(v))
			}
			st.Trigger.Build = b
		}
		common(errs, path, st, m)
		return st

	case *bkpipeline.GroupStep:
		st := &Step{Kind: KindGroup, Key: s.Key, Group: &Group{Steps: []*Step{}}}
		if s.Group != nil {
			st.Label = *s.Group
		}
		if inGroup {
			errs.add(path, "is a group inside a group, which Buildkite doesn't allow")
		}
		if len(s.Steps) == 0 {
			errs.add(field(path, "steps"), "is empty; a group needs at least one step")
		}
		for i, child := range s.Steps {
			if c := convert(errs, index(field(path, "steps"), i), child, true); c != nil {
				st.Group.Steps = append(st.Group.Steps, c)
			}
		}
		m := plainMap(s.RemainingFields)
		delete(m, "type")
		if v, ok := take(m, "notify"); ok && v != nil {
			st.Group.Notify = list(errs, field(path, "notify"), v)
		}
		common(errs, path, st, m)
		return st

	case *bkpipeline.UnknownStep:
		if cmd, ok := s.Contents.(string); ok {
			return &Step{Kind: KindCommand, Command: &Command{Command: cmd}}
		}
		o, _ := s.Contents.(*ordered.MapSA)
		if kind, why := unreadable(o); why != nil {
			errs.add(path, "can't be read as a %s step: %v", kind, why)
			return nil
		}
		m, _ := plain(s.Contents).(map[string]any)
		if t, ok := m["type"]; ok {
			errs.add(field(path, "type"), "is %v, want one of command, script, wait, waiter, block, input, manual, trigger, group", t)
		} else {
			errs.add(path, "has no attribute naming its type: want one of command, commands, plugins, wait, block, input, trigger, group")
		}
		return nil
	}
	errs.add(path, "is a %T, which Thresh doesn't model", s)
	return nil
}

// unreadable returns the kind of step o names, by its type or by its
// attributes as go-pipeline infers it, and why go-pipeline couldn't read o
// as that kind. It returns a nil reason when o names no kind it knows.
func unreadable(o *ordered.MapSA) (Kind, error) {
	if o == nil {
		return "", nil
	}
	var kind Kind
	if t, ok := o.Get("type"); ok {
		switch t {
		case "command", "script":
			kind = KindCommand
		case "wait", "waiter":
			kind = KindWait
		case "block", "manual":
			kind = KindBlock
		case "input":
			kind = KindInput
		case "trigger":
			kind = KindTrigger
		case "group":
			kind = KindGroup
		}
	} else {
		switch {
		case o.Contains("command") || o.Contains("commands") || o.Contains("plugins"):
			kind = KindCommand
		case o.Contains("wait") || o.Contains("waiter"):
			kind = KindWait
		case o.Contains("block") || o.Contains("manual"):
			kind = KindBlock
		case o.Contains("input"):
			kind = KindInput
		case o.Contains("trigger"):
			kind = KindTrigger
		case o.Contains("group"):
			kind = KindGroup
		}
	}
	var st bkpipeline.Step
	switch kind {
	case KindCommand:
		st = new(bkpipeline.CommandStep)
	case KindWait:
		st = &bkpipeline.WaitStep{Contents: map[string]any{}}
	case KindBlock, KindInput:
		st = &bkpipeline.InputStep{Contents: map[string]any{}}
	case KindTrigger:
		st = new(bkpipeline.TriggerStep)
	case KindGroup:
		st = new(bkpipeline.GroupStep)
	default:
		return "", nil
	}
	if err := ordered.Unmarshal(o, st); err != nil && warning.As(err) == nil {
		return kind, err
	}
	return "", nil
}

// common takes the attributes every kind of step may carry out of m, and
// leaves what remains in st.Raw.
func common(errs *Errors, path string, st *Step, m map[string]any) {
	for _, names := range [][]string{{"key", "id", "identifier"}, {"label", "name"}} {
		for _, name := range names {
			if v, ok := take(m, name); ok && v != nil {
				s := str(errs, field(path, name), v)
				if names[0] == "key" && st.Key == "" {
					st.Key = s
				} else if names[0] == "label" && st.Label == "" {
					st.Label = s
				}
			}
		}
	}
	if v, ok := take(m, "depends_on"); ok {
		st.ExplicitDependencies = true
		st.DependsOn = dependsOn(errs, field(path, "depends_on"), v)
	}
	st.AllowDependencyFailure = takeBool(errs, path, m, "allow_dependency_failure")
	st.If = takeString(errs, path, m, "if")
	if v, ok := take(m, "branches"); ok && v != nil {
		switch v := v.(type) {
		case string:
			st.Branches = strings.Fields(v)
		default:
			st.Branches = strs(errs, field(path, "branches"), v)
		}
	}
	v, hasAgents := take(m, "agents")
	alias, hasAlias := take(m, "agent_query_rules")
	hasAgents, hasAlias = hasAgents && v != nil, hasAlias && alias != nil
	switch {
	case hasAgents && hasAlias:
		errs.add(field(path, "agent_query_rules"), "repeats agents; set one of them")
	case hasAlias:
		v = alias
	}
	if v != nil {
		st.Agents = agents(errs, field(path, "agents"), v)
	}
	if v, ok := take(m, "env"); ok && v != nil {
		env := stringMap(errs, field(path, "env"), v)
		if len(env) > 0 {
			if st.Env == nil {
				st.Env = map[string]string{}
			}
			for k, val := range env {
				st.Env[k] = val
			}
		}
	}
	st.Priority = takeInt(errs, path, m, "priority")
	st.Concurrency = concurrency(errs, path, m)
	if v, ok := take(m, "retry"); ok && v != nil {
		st.Retry = retry(errs, field(path, "retry"), v)
	}
	if v, ok := take(m, "soft_fail"); ok && v != nil {
		st.SoftFail = softFail(errs, field(path, "soft_fail"), v)
	}
	st.TimeoutInMinutes = takeInt(errs, path, m, "timeout_in_minutes")
	st.Parallelism = takeInt(errs, path, m, "parallelism")
	st.CancelOnBuildFailing = takeBool(errs, path, m, "cancel_on_build_failing")
	if v, ok := take(m, "skip"); ok && v != nil {
		switch v := v.(type) {
		case bool:
			if v {
				st.Skip = &Skip{}
			}
		case string:
			if v != "" {
				st.Skip = &Skip{Reason: v}
			}
			if n := utf8.RuneCountInString(v); n > MaxSkipReason {
				errs.add(field(path, "skip"), "is a reason of %d characters, over Buildkite's limit of %d", n, MaxSkipReason)
			}
		default:
			errs.add(field(path, "skip"), "is %s, want a boolean or a reason", describe(v))
		}
	}
	if st.Kind != KindCommand {
		for _, name := range []string{"plugins", "matrix", "artifact_paths", "artifacts"} {
			if _, ok := m[name]; ok {
				errs.add(field(path, name), "applies only to command steps")
				delete(m, name)
			}
		}
	}
	if len(m) > 0 {
		st.Raw = m
	}
}

func dependsOn(errs *Errors, path string, v any) []Dependency {
	switch v := v.(type) {
	case nil:
		return nil
	case string:
		if v == "" {
			return nil
		}
		return []Dependency{{Key: v}}
	case []any:
		var deps []Dependency
		for i, item := range v {
			p := index(path, i)
			switch item := item.(type) {
			case string:
				deps = append(deps, Dependency{Key: item})
			case map[string]any:
				d := Dependency{}
				if s, ok := item["step"].(string); ok && s != "" {
					d.Key = s
				} else {
					errs.add(field(p, "step"), "names no step key")
				}
				if af, ok := item["allow_failure"]; ok {
					d.AllowFailure = boolean(errs, field(p, "allow_failure"), af)
				}
				deps = append(deps, d)
			default:
				errs.add(p, "is %s, want a step key or a map with step", describe(item))
			}
		}
		return deps
	}
	errs.add(path, "is %s, want a step key or a list of them", describe(v))
	return nil
}

func agents(errs *Errors, path string, v any) map[string]string {
	if items, ok := v.([]any); ok {
		out := map[string]string{}
		for i, item := range items {
			s, ok := item.(string)
			k, val, found := strings.Cut(s, "=")
			if !ok || !found || k == "" {
				errs.add(index(path, i), "is %s, want key=value", describe(item))
				continue
			}
			out[k] = val
		}
		return out
	}
	return stringMap(errs, path, v)
}

// concurrency merges the concurrency map or integer with
// concurrency_group and concurrency_method; a key the map sets, even to
// null, wins over the top-level attribute.
func concurrency(errs *Errors, path string, m map[string]any) *Concurrency {
	v, hasLimit := take(m, "concurrency")
	group, hasGroup := take(m, "concurrency_group")
	method, hasMethod := take(m, "concurrency_method")
	if !hasLimit && !hasGroup && !hasMethod {
		return nil
	}
	c := &Concurrency{}
	cancel := false
	if mm, ok := v.(map[string]any); ok {
		p := field(path, "concurrency")
		for _, k := range sortedKeys(mm) {
			if !slices.Contains([]string{"limit", "group", "method", "cancel_in_progress"}, k) {
				errs.add(field(p, k), "isn't a concurrency attribute")
			}
		}
		if l, ok := mm["limit"]; ok && l != nil {
			n := integer(errs, field(p, "limit"), l)
			c.Limit = &n
		}
		if g, ok := mm["group"]; ok {
			group, hasGroup = g, true
		}
		if me, ok := mm["method"]; ok {
			method, hasMethod = me, true
		}
		if ci, ok := mm["cancel_in_progress"]; ok && ci != nil {
			cancel = boolean(errs, field(p, "cancel_in_progress"), ci)
		}
	} else if v != nil {
		n := integer(errs, field(path, "concurrency"), v)
		c.Limit = &n
	}
	if hasGroup && group != nil {
		c.Group = str(errs, field(path, "concurrency_group"), group)
	}
	if hasMethod && method != nil {
		c.Method = str(errs, field(path, "concurrency_method"), method)
	}
	c.CancelInProgress = cancel
	if *c == (Concurrency{}) {
		return nil
	}
	return c
}

func retry(errs *Errors, path string, v any) *Retry {
	m, ok := v.(map[string]any)
	if !ok {
		errs.add(path, "is %s, want a map with automatic or manual", describe(v))
		return nil
	}
	r := &Retry{}
	for _, k := range sortedKeys(m) {
		val := m[k]
		p := field(path, k)
		switch k {
		case "automatic":
			r.Automatic = automatic(errs, p, val)
		case "manual":
			r.Manual = manual(errs, p, val)
		default:
			errs.add(p, "isn't a retry attribute")
		}
	}
	return r
}

func automatic(errs *Errors, path string, v any) []AutomaticRetry {
	switch v := v.(type) {
	case nil:
		return nil
	case bool:
		if !v {
			return nil
		}
		return []AutomaticRetry{newAutomaticRetry()}
	case map[string]any:
		return []AutomaticRetry{automaticRule(errs, path, v)}
	case []any:
		rules := make([]AutomaticRetry, 0, len(v))
		for i, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				errs.add(index(path, i), "is %s, want a map", describe(item))
				continue
			}
			rules = append(rules, automaticRule(errs, index(path, i), m))
		}
		return rules
	}
	errs.add(path, "is %s, want a boolean, a rule or a list of rules", describe(v))
	return nil
}

func newAutomaticRetry() AutomaticRetry {
	return AutomaticRetry{
		ExitStatus:   ExitStatus{Any: true},
		Signal:       Match{Any: true},
		SignalReason: Match{Any: true},
		Limit:        DefaultRetryLimit,
	}
}

func automaticRule(errs *Errors, path string, m map[string]any) AutomaticRetry {
	r := newAutomaticRetry()
	for _, k := range sortedKeys(m) {
		v := m[k]
		p := field(path, k)
		switch k {
		case "exit_status":
			if es := exitStatus(errs, p, v); es != nil {
				r.ExitStatus = *es
			}
		case "signal":
			r.Signal = match(errs, p, v)
		case "signal_reason":
			r.SignalReason = match(errs, p, v)
		case "limit":
			r.Limit = integer(errs, p, v)
		default:
			errs.add(p, "isn't an automatic retry attribute")
		}
	}
	return r
}

func manual(errs *Errors, path string, v any) *ManualRetry {
	switch v := v.(type) {
	case nil:
		return nil
	case bool:
		return &ManualRetry{Allowed: v}
	case map[string]any:
		r := &ManualRetry{Allowed: true}
		for _, k := range sortedKeys(v) {
			val := v[k]
			p := field(path, k)
			switch k {
			case "allowed":
				r.Allowed = boolean(errs, p, val)
			case "permit_on_passed":
				r.PermitOnPassed = boolean(errs, p, val)
			case "reason":
				r.Reason = str(errs, p, val)
			default:
				errs.add(p, "isn't a manual retry attribute")
			}
		}
		return r
	}
	errs.add(path, "is %s, want a boolean or a map", describe(v))
	return nil
}

func exitStatus(errs *Errors, path string, v any) *ExitStatus {
	switch v := v.(type) {
	case string:
		if v == "*" {
			return &ExitStatus{Any: true}
		}
		if n, err := strconv.Atoi(v); err == nil {
			return &ExitStatus{Codes: []int{n}}
		}
	case []any:
		es := &ExitStatus{}
		for i, item := range v {
			es.Codes = append(es.Codes, integer(errs, index(path, i), item))
		}
		return es
	default:
		if n, ok := asInt(v); ok {
			return &ExitStatus{Codes: []int{n}}
		}
	}
	errs.add(path, "is %s, want \"*\", an exit status or a list of them", describe(v))
	return nil
}

func match(errs *Errors, path string, v any) Match {
	switch v := v.(type) {
	case string:
		if v == "*" {
			return Match{Any: true}
		}
		return Match{Values: []string{v}}
	case []any:
		return Match{Values: strs(errs, path, v)}
	}
	errs.add(path, "is %s, want \"*\", a string or a list of strings", describe(v))
	return Match{Any: true}
}

func softFail(errs *Errors, path string, v any) *SoftFail {
	switch v := v.(type) {
	case bool:
		if v {
			return &SoftFail{All: true}
		}
		return nil
	case string:
		if b, err := strconv.ParseBool(v); err == nil {
			return softFail(errs, path, b)
		}
	case []any:
		sf := &SoftFail{}
		for i, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				errs.add(index(path, i), "is %s, want a map with exit_status", describe(item))
				continue
			}
			if es := exitStatus(errs, field(index(path, i), "exit_status"), m["exit_status"]); es != nil {
				sf.ExitStatuses = append(sf.ExitStatuses, *es)
			}
		}
		return sf
	}
	errs.add(path, "is %s, want a boolean or a list of exit statuses", describe(v))
	return nil
}

func matrix(errs *Errors, path string, m *bkpipeline.Matrix) *Matrix {
	out := &Matrix{Setup: map[string][]string(m.Setup)}
	if out.Setup == nil {
		out.Setup = map[string][]string{}
	}
	for _, k := range sortedKeys(m.RemainingFields) {
		errs.add(field(path, k), "isn't a matrix attribute")
	}
	for i, a := range m.Adjustments {
		if a == nil {
			errs.add(index(field(path, "adjustments"), i), "is empty")
			continue
		}
		ap := index(field(path, "adjustments"), i)
		adj := MatrixAdjustment{With: map[string]string(a.With), Skip: a.ShouldSkip()}
		for _, k := range sortedKeys(a.RemainingFields) {
			if k != "soft_fail" {
				errs.add(field(ap, k), "isn't an adjustment attribute; an adjustment changes only skip and soft_fail")
				continue
			}
			if adj.SoftFail = softFail(errs, field(ap, k), plain(a.RemainingFields[k])); adj.SoftFail == nil {
				adj.SoftFail = &SoftFail{}
			}
		}
		out.Adjustments = append(out.Adjustments, adj)
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	return slices.Sorted(maps.Keys(m))
}

func take(m map[string]any, name string) (any, bool) {
	v, ok := m[name]
	delete(m, name)
	return v, ok
}

func takeString(errs *Errors, path string, m map[string]any, name string) string {
	v, ok := take(m, name)
	if !ok || v == nil {
		return ""
	}
	return str(errs, field(path, name), v)
}

func takeStrings(errs *Errors, path string, m map[string]any, name string) []string {
	v, ok := take(m, name)
	if !ok || v == nil {
		return nil
	}
	return strs(errs, field(path, name), v)
}

func takeBool(errs *Errors, path string, m map[string]any, name string) bool {
	v, ok := take(m, name)
	if !ok || v == nil {
		return false
	}
	return boolean(errs, field(path, name), v)
}

func takeInt(errs *Errors, path string, m map[string]any, name string) int {
	v, ok := take(m, name)
	if !ok || v == nil {
		return 0
	}
	return integer(errs, field(path, name), v)
}

// str accepts a string, or a number or boolean written where a string is
// meant, in its YAML spelling.
func str(errs *Errors, path string, v any) string {
	switch v := v.(type) {
	case string:
		return v
	case int, int64, uint64, float64, bool:
		return fmt.Sprint(v)
	}
	errs.add(path, "is %s, want a string", describe(v))
	return ""
}

func strs(errs *Errors, path string, v any) []string {
	items, ok := v.([]any)
	if !ok {
		errs.add(path, "is %s, want a list of strings", describe(v))
		return nil
	}
	out := make([]string, 0, len(items))
	for i, item := range items {
		out = append(out, str(errs, index(path, i), item))
	}
	return out
}

func list(errs *Errors, path string, v any) []any {
	items, ok := v.([]any)
	if !ok {
		errs.add(path, "is %s, want a list", describe(v))
	}
	return items
}

func stringMap(errs *Errors, path string, v any) map[string]string {
	m, ok := v.(map[string]any)
	if !ok {
		errs.add(path, "is %s, want a map", describe(v))
		return nil
	}
	out := make(map[string]string, len(m))
	for _, k := range sortedKeys(m) {
		val := m[k]
		if val == nil {
			out[k] = ""
			continue
		}
		out[k] = str(errs, field(path, k), val)
	}
	return out
}

// boolean accepts a boolean, or the strings "true" and "false".
func boolean(errs *Errors, path string, v any) bool {
	switch v := v.(type) {
	case bool:
		return v
	case string:
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	errs.add(path, "is %s, want a boolean", describe(v))
	return false
}

// integer accepts a whole number, or a string holding one.
func integer(errs *Errors, path string, v any) int {
	if n, ok := asInt(v); ok {
		return n
	}
	if s, ok := v.(string); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return n
		}
	}
	errs.add(path, "is %s, want a whole number", describe(v))
	return 0
}

func asInt(v any) (int, bool) {
	switch v := v.(type) {
	case int:
		return v, true
	case int64:
		if v >= math.MinInt && v <= math.MaxInt {
			return int(v), true
		}
	case uint64:
		if v <= math.MaxInt {
			return int(v), true
		}
	case float64:
		// Every whole number a float64 holds exactly.
		if v == math.Trunc(v) && math.Abs(v) <= 1<<53 {
			return int(v), true
		}
	}
	return 0, false
}

func describe(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return fmt.Sprintf("the string %q", v)
	case bool:
		return fmt.Sprintf("the boolean %v", v)
	case int, int64, uint64, float64:
		return fmt.Sprintf("the number %v", v)
	case []any:
		return "a list"
	case map[string]any:
		return "a map"
	}
	return fmt.Sprintf("a %T", v)
}

// plain converts go-pipeline's ordered maps, recursively, into the plain
// maps and lists the model holds.
func plain(v any) any {
	switch v := v.(type) {
	case *ordered.MapSA:
		if v == nil {
			return nil
		}
		m := make(map[string]any, v.Len())
		for k, val := range v.All {
			m[k] = plain(val)
		}
		return m
	case *ordered.MapSS:
		if v == nil {
			return nil
		}
		m := make(map[string]any, v.Len())
		for k, val := range v.All {
			m[k] = val
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[k] = plain(val)
		}
		return m
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = plain(item)
		}
		return out
	}
	return v
}

// plainMap returns a plain copy of m, never nil.
func plainMap(m map[string]any) map[string]any {
	out, _ := plain(m).(map[string]any)
	if out == nil {
		out = map[string]any{}
	}
	return out
}

// rawMap returns a plain copy of m, or nil when it is empty.
func rawMap(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	return plainMap(m)
}

// viaJSON turns a go-pipeline value into plain maps and lists through its
// JSON form, which is the form the agent reads.
func viaJSON(v any) any {
	data, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var out any
	if json.Unmarshal(data, &out) != nil {
		return nil
	}
	return out
}

func isNil(v any) bool {
	switch v := v.(type) {
	case nil:
		return true
	case bkpipeline.Secrets:
		return len(v) == 0
	case *bkpipeline.Checkout:
		return v == nil
	case *bkpipeline.Cache:
		return v == nil
	}
	return false
}
