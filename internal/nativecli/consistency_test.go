package nativecli_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/steading-ai/workshop/surface"

	"github.com/steading-ai/thresh/internal/nativecli"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// identifying reports whether a field's name says it identifies a
// resource: an ID, a slug, a number or a key.
func identifying(name string) bool {
	return name == "id" || name == "slug" || name == "key" || name == "number" ||
		strings.HasSuffix(name, "_id") || strings.HasSuffix(name, "_slug") || strings.HasSuffix(name, "_number")
}

// outputOnly reports whether only the server sets fd, so no command takes
// it.
func outputOnly(fd protoreflect.FieldDescriptor) bool {
	b, _ := proto.GetExtension(fd.Options(), annotations.E_FieldBehavior).([]annotations.FieldBehavior)
	return slices.Contains(b, annotations.FieldBehavior_OUTPUT_ONLY)
}

// presentations returns, for each identifying field of m's request, how
// its command takes it: as an argument, as a flag of its own, or inside a
// JSON flag that holds a message, keyed by the field's own name.
func presentations(m surface.Method) map[string]string {
	out := map[string]string{}
	for i, p := range m.Positionals {
		if identifying(p) {
			out[p] = fmt.Sprintf("argument %d", i+1)
		}
	}
	fields := m.NewRequest().ProtoReflect().Descriptor().Fields()
	for _, f := range m.Flags {
		leaf := f.Field[strings.LastIndex(f.Field, ".")+1:]
		if identifying(leaf) {
			out[leaf] = "--" + f.Name
		}
		if f.Type != surface.FlagJSON {
			continue
		}
		fd := fields.ByName(protoreflect.Name(f.Field))
		if fd == nil || fd.Message() == nil || fd.IsMap() {
			continue
		}
		subs := fd.Message().Fields()
		for i := range subs.Len() {
			sub := subs.Get(i)
			name := string(sub.Name())
			if outputOnly(sub) || sub.Options().(*descriptorpb.FieldOptions).GetDeprecated() {
				continue
			}
			if _, taken := out[name]; !taken && identifying(name) {
				out[name] = "inside --" + f.Name
			}
		}
	}
	return out
}

// takenApart are the splits a command can't avoid, with why: limits set
// takes a list of limits, each naming its own pipeline_slug or queue_id,
// which no one flag per field can hold.
var takenApart = map[string]string{
	"limits pipeline_slug": "limits set takes a list of limits",
	"limits queue_id":      "limits set takes a list of limits",
}

// splits returns, for every noun of the tables' commands, each
// identifying field its commands take in more than one way, with how each
// command takes it.
func splits(tables []surface.Table) []string {
	type use struct{ command, how string }
	nouns := map[string]map[string][]use{}
	for _, t := range tables {
		for _, m := range t.Methods {
			for _, c := range m.Commands {
				words := strings.Fields(c)
				noun := strings.Join(words[:len(words)-1], " ")
				if nouns[noun] == nil {
					nouns[noun] = map[string][]use{}
				}
				for field, how := range presentations(m) {
					nouns[noun][field] = append(nouns[noun][field], use{c, how})
				}
			}
		}
	}
	var out []string
	for _, noun := range slices.Sorted(maps.Keys(nouns)) {
		for _, field := range slices.Sorted(maps.Keys(nouns[noun])) {
			uses := nouns[noun][field]
			hows := map[string]bool{}
			for _, u := range uses {
				hows[u.how] = true
			}
			if _, ok := takenApart[noun+" "+field]; len(hows) < 2 || ok {
				continue
			}
			var parts []string
			for _, u := range uses {
				parts = append(parts, u.command+": "+u.how)
			}
			slices.Sort(parts)
			out = append(out, fmt.Sprintf("%s's %s is taken %s", noun, field, strings.Join(parts, "; ")))
		}
	}
	return out
}

var _ = Describe("the command tree", Label(testsupport.Unit, testsupport.Req(29)), func() {
	It("takes each noun's identifying fields the same way in every command of the noun", func() {
		Expect(splits(nativecli.Tables())).To(BeEmpty())
	})
})
