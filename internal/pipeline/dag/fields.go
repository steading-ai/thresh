package dag

// FieldKind is a block or input step field's type.
type FieldKind string

// The field kinds (step_types/block_step.md).
const (
	TextField   FieldKind = "text"
	SelectField FieldKind = "select"
)

// Field is one of a block or input step's form fields, whose value becomes
// the build's meta-data under Key.
type Field struct {
	Kind     FieldKind `json:"kind"`
	Key      string    `json:"key"`
	Required bool      `json:"required"`
	// Default is a text field's default, or a select field's default
	// options.
	Default []string `json:"default,omitempty"`
	// Format is a text field's format, a regular expression its whole
	// value must match.
	Format string `json:"format,omitempty"`
	// Multiple lets a select field take more than one option.
	Multiple bool `json:"multiple,omitempty"`
	// Options are a select field's option values.
	Options []string `json:"options,omitempty"`
}
