package cond

import "fmt"

// Kind says what a ParseError is about.
type Kind int

// The kinds of ParseError.
const (
	// Syntax is a token where the grammar allows none.
	Syntax Kind = iota + 1
	// UnknownVariable names a variable the scope doesn't have.
	UnknownVariable
	// UnclosedString is a string literal with no closing quote.
	UnclosedString
	// InvalidRegex is a regular expression literal Thresh can't use.
	InvalidRegex
	// TypeMismatch applies an operator to a variable of the wrong type.
	TypeMismatch
	// TooLong is an expression longer than Options.MaxLength.
	TooLong
	// TooDeep nests more than MaxDepth levels.
	TooDeep
)

var kindNames = map[Kind]string{
	Syntax:          "syntax error",
	UnknownVariable: "unknown variable",
	UnclosedString:  "unclosed string",
	InvalidRegex:    "invalid regular expression",
	TypeMismatch:    "type mismatch",
	TooLong:         "expression too long",
	TooDeep:         "expression too deep",
}

func (k Kind) String() string { return kindNames[k] }

// ParseError is an expression Parse refuses, and where: Line and Column
// count from 1, Column in characters.
type ParseError struct {
	Kind    Kind
	Line    int
	Column  int
	Message string
}

func (e *ParseError) Error() string {
	return fmt.Sprintf("line %d, column %d: %s: %s", e.Line, e.Column, e.Kind, e.Message)
}

// EvalError is an expression that parsed but can't be evaluated against
// the Context it was given, such as a value of the wrong type.
type EvalError struct {
	Line    int
	Column  int
	Message string
}

func (e *EvalError) Error() string {
	return fmt.Sprintf("line %d, column %d: %s", e.Line, e.Column, e.Message)
}

// position returns the line and column of byte offset off in src.
func position(src string, off int) (line, col int) {
	line, col = 1, 1
	for i, r := range src {
		if i >= off {
			break
		}
		if r == '\n' {
			line, col = line+1, 1
			continue
		}
		col++
	}
	return line, col
}
