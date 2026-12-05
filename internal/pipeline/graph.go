package pipeline

import (
	"fmt"
	"regexp"
	"slices"

	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

// Graph builds the dependency graph of a build's steps from p. include
// reports whether the build has a step, once its if and branches are
// evaluated; a step it excludes makes no node, nor does one whose skip
// attribute is set, and a dependency on either is ignored, as Buildkite
// treats a skipped step as satisfied (depends_on.md). A group excluded
// takes its steps with it, and a group whose steps are all excluded is
// left out too. p is expected to have passed Validate.
func Graph(p *Pipeline, include func(*Step) bool) (*dag.Graph, error) {
	var errs Errors
	omitted := map[string]bool{}
	steps := graphSteps(&errs, p.Steps, "steps", include, omitted, nil)
	if err := errs.err(); err != nil {
		return nil, err
	}
	return dag.New(steps, omitted)
}

// Node is a step of an upload and the node Insert gave it.
type Node struct {
	ID   dag.ID
	Step *Step
}

// Insert returns g with p's steps inserted as an upload from the step at
// node after inserts them (dag.Insert), building their nodes as Graph
// does, and each included step with its node, a group before its steps.
// remove is dag.Insert's.
func Insert(g *dag.Graph, after dag.ID, p *Pipeline, include func(*Step) bool, remove func(dag.ID) bool) (*dag.Graph, []Node, error) {
	var errs Errors
	omitted := map[string]bool{}
	var placed []*Step
	steps := graphSteps(&errs, p.Steps, "steps", include, omitted, &placed)
	if err := errs.err(); err != nil {
		return nil, nil, err
	}
	out, ids, err := dag.Insert(g, after, steps, omitted, remove)
	if err != nil {
		return nil, nil, err
	}
	if len(ids) != len(placed) {
		return nil, nil, fmt.Errorf("the upload made %d nodes for %d steps", len(ids), len(placed))
	}
	nodes := make([]Node, len(ids))
	for i, id := range ids {
		nodes[i] = Node{ID: id, Step: placed[i]}
	}
	return out, nodes, nil
}

// graphSteps converts the steps include admits into the graph's, and
// appends each, a group before its steps, to placed when it isn't nil:
// the order dag.New numbers them in.
func graphSteps(errs *Errors, steps []*Step, path string, include func(*Step) bool, omitted map[string]bool, placed *[]*Step) []dag.Step {
	var out []dag.Step
	for i, st := range steps {
		p := index(path, i)
		if st.Skip != nil || !include(st) {
			omit(st, omitted)
			continue
		}
		mark := 0
		if placed != nil {
			mark = len(*placed)
			*placed = append(*placed, st)
		}
		ds := dag.Step{
			Kind:                   dag.Kind(st.Kind),
			Key:                    st.Key,
			Path:                   p,
			ExplicitDependencies:   st.ExplicitDependencies,
			AllowDependencyFailure: st.AllowDependencyFailure,
			CancelOnBuildFailing:   st.CancelOnBuildFailing,
		}
		for _, d := range st.DependsOn {
			ds.DependsOn = append(ds.DependsOn, dag.Dependency{Key: d.Key, AllowFailure: d.AllowFailure})
		}
		switch {
		case st.Wait != nil:
			ds.ContinueOnFailure = st.Wait.ContinueOnFailure
		case st.Input != nil:
			ds.BlockedState = st.Input.BlockedState
			ds.Fields = fields(errs, field(p, "fields"), st.Input.Fields)
		case st.Group != nil:
			ds.Steps = graphSteps(errs, st.Group.Steps, field(p, "steps"), include, omitted, placed)
			if len(ds.Steps) == 0 {
				omit(st, omitted)
				if placed != nil {
					*placed = (*placed)[:mark]
				}
				continue
			}
		}
		out = append(out, ds)
	}
	return out
}

func omit(st *Step, omitted map[string]bool) {
	if st.Key != "" {
		omitted[st.Key] = true
	}
	if st.Group != nil {
		for _, m := range st.Group.Steps {
			omit(m, omitted)
		}
	}
}

// fieldKey is the characters step_types/block_step.md allows in a field's
// key.
var fieldKey = regexp.MustCompile(`^[A-Za-z0-9/_-]+$`)

// fields parses a block or input step's fields as step_types/block_step.md
// describes them. A text field's format is compiled as RE2 and anchored at
// both ends, where Buildkite follows the HTML pattern attribute, whose
// syntax is JavaScript's.
func fields(errs *Errors, path string, raw []any) []dag.Field {
	var out []dag.Field
	for i, item := range raw {
		p := index(path, i)
		m, ok := item.(map[string]any)
		if !ok {
			errs.add(p, "is %s, want a text or select field", describe(item))
			continue
		}
		f := dag.Field{Required: true}
		_, text := m["text"]
		_, sel := m["select"]
		switch {
		case text && sel:
			errs.add(p, "is both a text and a select field")
		case text:
			f.Kind = dag.TextField
		case sel:
			f.Kind = dag.SelectField
		default:
			errs.add(p, "is neither a text nor a select field")
		}
		if k, ok := m["key"].(string); !ok || !fieldKey.MatchString(k) {
			errs.add(field(p, "key"), "is %s, want letters, digits, slashes, dashes or underscores", describe(m["key"]))
		} else {
			f.Key = k
		}
		if v, ok := m["required"]; ok {
			f.Required = boolean(errs, field(p, "required"), v)
		}
		if v, ok := m["multiple"]; ok && f.Kind == dag.SelectField {
			f.Multiple = boolean(errs, field(p, "multiple"), v)
		}
		if f.Kind == dag.TextField {
			if v, ok := m["format"]; ok && v != nil {
				f.Format = str(errs, field(p, "format"), v)
				if _, err := regexp.Compile(`^(?:` + f.Format + `)$`); err != nil {
					errs.add(field(p, "format"), "isn't a regular expression Thresh can use: %v", err)
				}
			}
		}
		if f.Kind == dag.SelectField {
			opts, _ := m["options"].([]any)
			if len(opts) == 0 {
				errs.add(field(p, "options"), "is %s, want a list of at least one option", describe(m["options"]))
			}
			for j, o := range opts {
				op := index(field(p, "options"), j)
				om, ok := o.(map[string]any)
				value, vok := om["value"].(string)
				if _, lok := om["label"].(string); !ok || !vok || !lok {
					errs.add(op, "is %s, want a map with a label and a value", describe(o))
					continue
				}
				f.Options = append(f.Options, value)
			}
		}
		if v, ok := m["default"]; ok && v != nil {
			switch v := v.(type) {
			case []any:
				if f.Kind != dag.SelectField || !f.Multiple {
					errs.add(field(p, "default"), "is a list, which only a select field with multiple set takes")
				}
				for j, d := range v {
					f.Default = append(f.Default, str(errs, index(field(p, "default"), j), d))
				}
			default:
				f.Default = []string{str(errs, field(p, "default"), v)}
			}
			if f.Kind == dag.SelectField {
				for _, d := range f.Default {
					if !slices.Contains(f.Options, d) {
						errs.add(field(p, "default"), "names %q, which isn't one of the options' values", d)
					}
				}
			}
		}
		out = append(out, f)
	}
	return out
}
