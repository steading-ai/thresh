package state

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
)

// The markers around the generated part of docs/state-machines.md.
const (
	BeginMarker = "<!-- statediagram:begin -->"
	EndMarker   = "<!-- statediagram:end -->"
)

// Render writes each machine as a Mermaid state diagram and a table of
// its transitions and effects.
func Render(machines []Description) string {
	var b strings.Builder
	for i, d := range machines {
		if i > 0 {
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "### %s\n\n```mermaid\nstateDiagram-v2\n    [*] --> %s\n", titleCase(d.Name), d.Initial)
		type edge struct{ from, to string }
		var order []edge
		labels := map[edge][]string{}
		for _, t := range d.Transitions {
			e := edge{t.From, t.To}
			if _, seen := labels[e]; !seen {
				order = append(order, e)
			}
			labels[e] = append(labels[e], t.Event)
		}
		for _, e := range order {
			fmt.Fprintf(&b, "    %s --> %s: %s\n", e.from, e.to, strings.Join(labels[e], ", "))
		}
		for _, t := range d.Terminal {
			fmt.Fprintf(&b, "    %s --> [*]\n", t)
		}
		b.WriteString("```\n\n")
		fmt.Fprintf(&b, "Created in `%s`, with effects: %s.\n\n", d.Initial, effectList(d.InitialEffects))
		b.WriteString("| From | Event | To | Effects |\n|---|---|---|---|\n")
		for _, t := range d.Transitions {
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | %s |\n", t.From, t.Event, t.To, effectList(t.Effects))
		}
	}
	return b.String()
}

func effectList(effects []Effect) string {
	if len(effects) == 0 {
		return "none"
	}
	names := make([]string, len(effects))
	for i, e := range effects {
		names[i] = "`" + e.String() + "`"
	}
	return strings.Join(names, ", ")
}

func titleCase(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// ErrNoMarkers reports a document without the generated section's
// markers.
var ErrNoMarkers = errors.New("no " + BeginMarker + " and " + EndMarker + " markers")

// Document returns doc with the text between its markers replaced by the
// rendered machines.
func Document(doc []byte) ([]byte, error) {
	begin := bytes.Index(doc, []byte(BeginMarker))
	end := bytes.Index(doc, []byte(EndMarker))
	if begin < 0 || end < begin {
		return nil, ErrNoMarkers
	}
	var out bytes.Buffer
	out.Write(doc[:begin+len(BeginMarker)])
	out.WriteString("\n\n")
	out.WriteString(Render(Machines()))
	out.WriteString("\n")
	out.Write(doc[end:])
	return out.Bytes(), nil
}
