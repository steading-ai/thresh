// Command tracereq checks that the specs name what they cover (R37). A spec
// names a requirement of docs/requirements.md with the Ginkgo label
// req:R<n>, and an operation of docs/compatibility/matrix.yaml with
// op:<operation id>; a label on a container covers every spec inside it.
//
// It reads labels from the Go syntax tree, not the text: it evaluates
// string literals, constants, package-level and local variables, the
// arguments of Label, Labels literals and append, strconv.Itoa, and calls
// to functions of the module whose body is a single return, such as
// testsupport.Req. A part of a label it can't evaluate, such as a field of
// a parameter, is passed over; the report lists the arguments of Label
// calls and Labels literals it couldn't evaluate.
//
// It always fails on a req: or op: label that is malformed or names an ID
// that doesn't exist. With -strict it also fails while a requirement, or an
// operation whose disposition is supported, has no spec. A pending spec, one
// in a pending container included, covers nothing. A table whose entries
// are declared outside it, such as in a variable, counts as one spec.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// run is the command; it returns the exit status: 0, 1 for a problem or,
// with -strict, an uncovered ID, and 2 when the check can't run.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("tracereq", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("root", ".", "the module's root directory")
	format := fs.String("o", "table", "the report's format: table or json")
	strict := fs.Bool("strict", false, "also fail while a requirement or supported operation has no spec")
	quiet := fs.Bool("q", false, "print only problems, not the report")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *format != "table" && *format != "json" {
		say(stderr, "tracereq: -o is table or json, not %q\n", *format)
		return 2
	}
	rep, err := trace(*root)
	if err != nil {
		say(stderr, "tracereq: %v\n", err)
		return 2
	}
	if !*quiet {
		if *format == "json" {
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			if err := enc.Encode(rep); err != nil {
				say(stderr, "tracereq: %v\n", err)
				return 2
			}
		} else {
			writeTable(stdout, rep)
		}
	}
	status := 0
	for _, p := range rep.Problems {
		say(stderr, "%s\n", p)
		status = 1
	}
	if *strict && len(rep.Uncovered) > 0 {
		say(stderr, "tracereq: no spec covers %s\n", strings.Join(rep.Uncovered, ", "))
		status = 1
	}
	return status
}

// say writes to the terminal; a failed write has nowhere to be reported.
func say(w io.Writer, format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }

// writeTable prints one row per ID, then a count of what is covered.
func writeTable(w io.Writer, rep Coverage) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	say(tw, "ID\tKIND\tSTATUS\tCOVERED BY\n")
	var reqs, reqsCovered, ops, opsCovered int
	for _, id := range rep.IDs {
		kind := id.Kind
		if id.Disposition != "" {
			kind += " (" + id.Disposition + ")"
		}
		status := "covered"
		switch {
		case len(id.CoveredBy) == 0 && id.Required:
			status = "UNCOVERED"
		case len(id.CoveredBy) == 0:
			status = "-"
		}
		say(tw, "%s\t%s\t%s\t%s\n", id.ID, kind, status, strings.Join(id.CoveredBy, ", "))
		if !id.Required {
			continue
		}
		covered := len(id.CoveredBy) > 0
		if id.Kind == kindRequirement {
			reqs++
			if covered {
				reqsCovered++
			}
		} else {
			ops++
			if covered {
				opsCovered++
			}
		}
	}
	_ = tw.Flush()
	say(w, "\n%d of %d requirements and %d of %d supported operations have a spec.\n", reqsCovered, reqs, opsCovered, ops)
	if len(rep.Unresolved) > 0 {
		say(w, "These label arguments can't be read without running the code, so they are neither checked nor credited: %s\n", strings.Join(rep.Unresolved, ", "))
	}
}
