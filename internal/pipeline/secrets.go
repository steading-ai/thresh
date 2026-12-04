package pipeline

// InheritSecrets gives each command step of p the pipeline's top-level
// secrets after its own, as the agent merges them before it signs a step
// (docs/specs/012-secrets-oidc-repository-credentials.md "Caller 1"): a
// step's entries first, then the pipeline's, at most one per environment
// variable, the first winning, and a pipeline entry that names no
// environment variable left out.
func InheritSecrets(p *Pipeline) {
	top, _ := p.Raw["secrets"].([]any)
	if len(top) == 0 {
		return
	}
	for _, st := range p.Steps {
		if st.Kind != KindCommand {
			continue
		}
		own, _ := st.Raw["secrets"].([]any)
		seen := map[string]bool{}
		merged := make([]any, 0, len(own)+len(top))
		for _, s := range own {
			if v := envVar(s); v != "" {
				seen[v] = true
			}
			merged = append(merged, s)
		}
		for _, s := range top {
			v := envVar(s)
			if v == "" || seen[v] {
				continue
			}
			seen[v] = true
			merged = append(merged, s)
		}
		if st.Raw == nil {
			st.Raw = map[string]any{}
		}
		st.Raw["secrets"] = merged
	}
}

// envVar is the environment variable a secret entry names, or "".
func envVar(s any) string {
	m, _ := s.(map[string]any)
	v, _ := m["environment_variable"].(string)
	return v
}
