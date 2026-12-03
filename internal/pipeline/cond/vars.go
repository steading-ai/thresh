package cond

// Scope is where an expression is evaluated, which decides the variables
// it may use.
type Scope int

// The scopes.
const (
	// StepScope is a step's `if`, evaluated at upload.
	StepScope Scope = iota
	// NotificationScope is a notification's `if`, evaluated when the build
	// or step it reports on finishes; it adds the build's state and the
	// step variables.
	NotificationScope
)

// Type is the type a variable's value has when it isn't null.
type Type int

// The variable types.
const (
	String Type = iota + 1
	Integer
	Boolean
	Array
)

var typeNames = map[Type]string{String: "a string", Integer: "an integer", Boolean: "a boolean", Array: "an array"}

func (t Type) String() string { return typeNames[t] }

// stepVariables are the variables of the Buildkite conditionals page
// (buildkite/docs pages/pipelines/configure/conditionals.md, "Variables")
// that a step's `if` may use.
var stepVariables = map[string]Type{
	"build.author.email":                    String,
	"build.author.id":                       String,
	"build.author.name":                     String,
	"build.author.teams":                    Array,
	"build.branch":                          String,
	"build.commit":                          String,
	"build.creator.email":                   String,
	"build.creator.id":                      String,
	"build.creator.name":                    String,
	"build.creator.teams":                   Array,
	"build.id":                              String,
	"build.message":                         String,
	"build.number":                          Integer,
	"build.pull_request.base_branch":        String,
	"build.pull_request.id":                 String,
	"build.pull_request.draft":              Boolean,
	"build.pull_request.labels":             Array,
	"build.pull_request.label":              String,
	"build.pull_request.repository":         String,
	"build.pull_request.repository.fork":    Boolean,
	"build.pull_request.requested_reviewer": String,
	"build.pull_request.requested_team":     String,
	"build.merge_queue.base_branch":         String,
	"build.merge_queue.base_commit":         String,
	"build.scm.committer.email":             String,
	"build.scm.committer.name":              String,
	"build.source":                          String,
	"build.source_event":                    String,
	"build.source_action":                   String,
	"build.tag":                             String,
	"pipeline.default_branch":               String,
	"pipeline.id":                           String,
	"pipeline.repository":                   String,
	"pipeline.slug":                         String,
	"organization.id":                       String,
	"organization.slug":                     String,
}

// notificationVariables are the variables only a notification's `if` may
// use, on top of stepVariables.
var notificationVariables = map[string]Type{
	"build.state":              String,
	"pipeline.started_failing": Boolean,
	"pipeline.started_passing": Boolean,
	"step.id":                  String,
	"step.key":                 String,
	"step.label":               String,
	"step.type":                String,
	"step.state":               String,
	"step.outcome":             String,
}

// Variables returns the variables scope allows, and their types.
func Variables(scope Scope) map[string]Type {
	out := make(map[string]Type, len(stepVariables)+len(notificationVariables))
	for k, v := range stepVariables {
		out[k] = v
	}
	if scope == NotificationScope {
		for k, v := range notificationVariables {
			out[k] = v
		}
	}
	return out
}

// envFunction is the one function, build.env("NAME").
const envFunction = "build.env"
