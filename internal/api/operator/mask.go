package operator

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/steading-ai/thresh/internal/api/request"
)

// merge sets each field of dst that paths names to src's value, clearing
// it where src leaves it unset (AIP-134). With no paths it takes the
// fields src sets. mutable are the fields an update may change; the
// immutable ones may be named only with the value dst already has, and
// any other field, such as the resource's identifier or an output, is
// ignored when src sets it and refused when paths names it. resource
// names the request's field holding src, for errors.
func merge(dst, src proto.Message, paths []string, resource string, mutable, immutable []string) error {
	d, s := dst.ProtoReflect(), src.ProtoReflect()
	if len(paths) == 0 {
		s.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			if n := string(fd.Name()); slices.Contains(mutable, n) || slices.Contains(immutable, n) {
				paths = append(paths, n)
			}
			return true
		})
	}
	fields := d.Descriptor().Fields()
	for _, p := range paths {
		fd := fields.ByName(protoreflect.Name(p))
		switch {
		case fd == nil || !slices.Contains(mutable, p) && !slices.Contains(immutable, p):
			return request.Invalid("update_mask", fmt.Sprintf("update_mask names %q, which an update can't change", p))
		case slices.Contains(immutable, p):
			if !d.Get(fd).Equal(s.Get(fd)) {
				return request.Invalid(resource+"."+p, fmt.Sprintf("%s can't change once created", p))
			}
		case s.Has(fd):
			d.Set(fd, s.Get(fd))
		default:
			d.Clear(fd)
		}
	}
	return nil
}
