package synthetic

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Prefix starts every command that selects a behaviour.
const Prefix = "synthetic:"

// Kind is what a synthetic agent does with the job it acquired.
type Kind string

// The behaviours a job's command selects.
const (
	// Normal runs for Duration, logging BytesPerSecond, and finishes with
	// exit status 0.
	Normal Kind = "normal"
	// Fail runs like Normal and finishes with exit status Exit.
	Fail Kind = "fail"
	// CrashAfter stops the agent after Phase succeeds, sending nothing
	// more: no finish, no disconnect. The environment's entry point exits
	// with status 1.
	CrashAfter Kind = "crash_after"
	// StallHeartbeat starts the job and then falls silent, sending no
	// heartbeat, poll, chunk or finish, until the environment is
	// terminated.
	StallHeartbeat Kind = "stall_heartbeat"
	// DuplicateFinish runs like Normal and sends its finish twice, the
	// second identical to the first, as a retry after a lost answer does.
	DuplicateFinish Kind = "duplicate_finish"
	// SlowAcquire takes the first acquire's answer as lost: it waits Delay
	// and acquires again, as the agent does when a response times out, and
	// then runs like Normal.
	SlowAcquire Kind = "slow_acquire"
)

// Phase is where a CrashAfter agent stops.
type Phase string

// The phases an agent can crash after.
const (
	// AfterAcquire stops once the job is acquired, before it starts.
	AfterAcquire Phase = "acquire"
	// AfterStart stops once the job is started.
	AfterStart Phase = "start"
	// AfterFinish stops once the job is finished, before the agent pings
	// or disconnects.
	AfterFinish Phase = "finish"
)

// Behaviour is what one synthetic agent does, selected by its job's
// command.
type Behaviour struct {
	Kind Kind
	// Duration is how long the job runs.
	Duration time.Duration
	// BytesPerSecond is how fast it logs.
	BytesPerSecond int
	// Exit is the exit status a Fail job finishes with.
	Exit int
	// Phase is where a CrashAfter agent stops.
	Phase Phase
	// FirstOnly makes a CrashAfter agent stop only on its job's first
	// attempt; a retry runs as Normal with the defaults (Attempt).
	FirstOnly bool
	// Delay is how long a SlowAcquire agent waits before acquiring again.
	Delay time.Duration
}

// The defaults of a behaviour whose command leaves them out.
const (
	DefaultDuration       = time.Second
	DefaultBytesPerSecond = 1000
)

// Select maps a job's command to its behaviour:
//
//	synthetic:normal[:<duration>[:<rate>]]
//	synthetic:fail:<exit>[:<duration>[:<rate>]]
//	synthetic:crash_after:acquire|start|finish[:first]
//	synthetic:stall_heartbeat
//	synthetic:duplicate_finish[:<duration>[:<rate>]]
//	synthetic:slow_acquire:<delay>[:<duration>[:<rate>]]
//
// A duration is a Go duration such as 30s; a rate is a whole number of
// bytes a second with the suffix bps, kbps (thousands) or mbps
// (millions), such as 2kbps. A command without Prefix, or one that
// doesn't parse, is an error.
func Select(command string) (Behaviour, error) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(command), Prefix)
	if !ok {
		return Behaviour{}, fmt.Errorf("synthetic: command %q doesn't start with %q", command, Prefix)
	}
	parts := strings.Split(rest, ":")
	b := Behaviour{Kind: Kind(parts[0]), Duration: DefaultDuration, BytesPerSecond: DefaultBytesPerSecond}
	args := parts[1:]
	bad := func(why string) (Behaviour, error) {
		return Behaviour{}, fmt.Errorf("synthetic: command %q: %s", command, why)
	}
	switch b.Kind {
	case Normal, DuplicateFinish:
	case Fail:
		if len(args) == 0 {
			return bad("fail needs an exit status")
		}
		code, err := strconv.Atoi(args[0])
		if err != nil {
			return bad("exit status " + args[0] + " isn't an integer")
		}
		b.Exit, args = code, args[1:]
	case SlowAcquire:
		if len(args) == 0 {
			return bad("slow_acquire needs a delay")
		}
		d, err := time.ParseDuration(args[0])
		if err != nil || d < 0 {
			return bad("delay " + args[0] + " isn't a non-negative duration")
		}
		b.Delay, args = d, args[1:]
	case CrashAfter:
		if len(args) == 2 && args[1] == "first" {
			b.FirstOnly, args = true, args[:1]
		}
		if len(args) != 1 {
			return bad("crash_after needs one phase, acquire, start or finish, and optionally first")
		}
		switch p := Phase(args[0]); p {
		case AfterAcquire, AfterStart, AfterFinish:
			b.Phase = p
		default:
			return bad("phase " + args[0] + " isn't acquire, start or finish")
		}
		return b, nil
	case StallHeartbeat:
		if len(args) != 0 {
			return bad("stall_heartbeat takes no arguments")
		}
		return b, nil
	default:
		return bad("unknown behaviour " + string(b.Kind))
	}
	if len(args) > 2 {
		return bad("too many arguments")
	}
	if len(args) > 0 {
		d, err := time.ParseDuration(args[0])
		if err != nil || d < 0 {
			return bad("duration " + args[0] + " isn't a non-negative duration")
		}
		b.Duration = d
	}
	if len(args) > 1 {
		r, err := rate(args[1])
		if err != nil {
			return bad(err.Error())
		}
		b.BytesPerSecond = r
	}
	return b, nil
}

// Attempt is the behaviour for the attempt whose BUILDKITE_RETRY_COUNT
// is retries: b, except that a FirstOnly CrashAfter retried runs as
// Normal with the defaults.
func (b Behaviour) Attempt(retries string) Behaviour {
	if b.Kind == CrashAfter && b.FirstOnly && retries != "" && retries != "0" {
		return Behaviour{Kind: Normal, Duration: DefaultDuration, BytesPerSecond: DefaultBytesPerSecond}
	}
	return b
}

// rate parses a logging rate such as 2kbps.
func rate(s string) (int, error) {
	mult := 1
	var num string
	switch {
	case strings.HasSuffix(s, "mbps"):
		mult, num = 1_000_000, strings.TrimSuffix(s, "mbps")
	case strings.HasSuffix(s, "kbps"):
		mult, num = 1_000, strings.TrimSuffix(s, "kbps")
	case strings.HasSuffix(s, "bps"):
		num = strings.TrimSuffix(s, "bps")
	default:
		return 0, fmt.Errorf("rate %s has no bps, kbps or mbps suffix", s)
	}
	n, err := strconv.Atoi(num)
	if err != nil || n < 0 || n > 100_000_000/mult {
		return 0, fmt.Errorf("rate %s isn't a whole number of bytes a second up to 100mbps", s)
	}
	return n * mult, nil
}
