package compat

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// Classes returns how a protocol question can be triaged;
// docs/compatibility/open-questions.md says what each means.
func Classes() []string {
	return []string{"decided", "experiment", "not-applicable", "safeguard"}
}

// Question is one row of docs/compatibility/open-questions.md.
type Question struct {
	ID       string
	Class    string
	Owner    string
	Decision string
}

var (
	indexLine   = regexp.MustCompile(`^- \*\*(Q-\d{3}-\d{2}):\*\*`)
	triageRow   = regexp.MustCompile(`^\| (Q-\d{3}-\d{2}) \| ([^|]*) \| ([^|]*) \| (.*) \|$`)
	alias       = regexp.MustCompile(`^t-[a-z0-9]+(-[a-z0-9]+)*$`)
	agentVer    = regexp.MustCompile(`\bv\d+\.\d+\.\d+\b`)
	removalWhen = "Remove when"
)

// QuestionIDs reads the question IDs of docs/specs/016-open-questions.md's
// index, in order: every line that starts `- **Q-`.
func QuestionIDs(path string) ([]string, error) {
	var ids []string
	err := eachLine(path, func(line string) {
		if m := indexLine.FindStringSubmatch(line); m != nil {
			ids = append(ids, m[1])
		}
	})
	return ids, err
}

// LoadQuestions reads the triage table's rows, in order. An owner written
// as code, a path, loses its backticks. A line that starts like a row and
// doesn't parse as one is an error.
func LoadQuestions(path string) ([]Question, error) {
	var qs []Question
	var bad []error
	err := eachLine(path, func(line string) {
		m := triageRow.FindStringSubmatch(line)
		if m == nil {
			if strings.HasPrefix(line, "| Q-") {
				bad = append(bad, fmt.Errorf("%s: a row that isn't id | class | owner | decision: %s", path, line))
			}
			return
		}
		qs = append(qs, Question{
			ID:       m[1],
			Class:    strings.TrimSpace(m[2]),
			Owner:    strings.Trim(strings.TrimSpace(m[3]), "`"),
			Decision: strings.TrimSpace(m[4]),
		})
	})
	return qs, errors.Join(append(bad, err)...)
}

func eachLine(path string, f func(string)) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	s := bufio.NewScanner(bytes.NewReader(data))
	for s.Scan() {
		f(s.Text())
	}
	return s.Err()
}

// CheckQuestions reports where the triage disagrees with the index's IDs:
// an ID missing, repeated, unknown or out of order, a class outside
// Classes(), an owner that is neither a node alias nor a path that exists
// under root, an alias outside aliases, an empty decision, an experiment owned by no node, and a
// safeguard that names no agent version or no removal condition.
func CheckQuestions(qs []Question, ids, aliases []string, root string) error {
	var errs []error
	seen := map[string]bool{}
	var order []string
	for _, q := range qs {
		fail := func(format string, args ...any) {
			errs = append(errs, fmt.Errorf("%s: "+format, append([]any{q.ID}, args...)...))
		}
		if seen[q.ID] {
			fail("listed twice")
			continue
		}
		seen[q.ID] = true
		if !slices.Contains(ids, q.ID) {
			fail("not in the index")
			continue
		}
		order = append(order, q.ID)
		if !slices.Contains(Classes(), q.Class) {
			fail("class %q isn't one of %v", q.Class, Classes())
		}
		switch {
		case q.Owner == "":
			fail("has no owner")
		case alias.MatchString(q.Owner):
			if !slices.Contains(aliases, q.Owner) {
				fail("owner %q isn't a known node alias", q.Owner)
			}
		default:
			if _, err := os.Stat(filepath.Join(root, q.Owner)); err != nil {
				fail("owner %q is neither a node alias nor a path that exists", q.Owner)
			}
		}
		if q.Decision == "" {
			fail("gives no decision or reason")
		}
		if q.Class == "experiment" && !alias.MatchString(q.Owner) {
			fail("is an experiment, so its owner must be a node, not %q", q.Owner)
		}
		if q.Class == "safeguard" && (!agentVer.MatchString(q.Decision) || !strings.Contains(q.Decision, removalWhen)) {
			fail("is a safeguard, so it names the agent versions it affects and says %q", removalWhen)
		}
	}
	for _, id := range ids {
		if !seen[id] {
			errs = append(errs, fmt.Errorf("%s: in the index but not the triage", id))
		}
	}
	if len(errs) == 0 && !slices.Equal(order, ids) {
		errs = append(errs, errors.New("the triage isn't in the index's order"))
	}
	return errors.Join(errs...)
}
