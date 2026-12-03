// Package cond evaluates the conditions Buildkite evaluates when a
// pipeline is uploaded: a step's `if` expression and its `branches`
// filter. It is pure: Parse reads an expression, Eval evaluates it against
// a Context that resolves variables, and MatchBranches tests a branch.
// docs/conditionals.md gives the grammar, the variables and where Thresh
// differs from Buildkite.
package cond
