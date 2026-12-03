package cond

import "strings"

// MatchBranches reports whether branch passes a step's `branches` filter:
// patterns where * matches any run of characters, / included, and a
// leading ! negates. The branch passes when no negative pattern matches it
// and, if there are positive patterns, at least one matches
// (buildkite/docs pages/pipelines/configure/workflows/branch_configuration.md,
// "Branch pattern examples"). No patterns pass every branch.
func MatchBranches(patterns []string, branch string) bool {
	positive, matched := false, false
	for _, p := range patterns {
		if neg, ok := strings.CutPrefix(p, "!"); ok {
			if glob(neg, branch) {
				return false
			}
			continue
		}
		positive = true
		matched = matched || glob(p, branch)
	}
	return matched || !positive
}

// glob matches s against pattern, where * matches any run of characters.
func glob(pattern, s string) bool {
	px, sx := 0, 0
	star, retry := -1, 0
	for sx < len(s) {
		switch {
		case px < len(pattern) && pattern[px] == '*':
			star, retry = px, sx
			px++
		case px < len(pattern) && pattern[px] == s[sx]:
			px++
			sx++
		case star >= 0:
			retry++
			px, sx = star+1, retry
		default:
			return false
		}
	}
	for px < len(pattern) && pattern[px] == '*' {
		px++
	}
	return px == len(pattern)
}
