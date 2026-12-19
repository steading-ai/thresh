package timers

import (
	"fmt"
	"strings"
	"time"
)

// The environment variables FromEnv reads.
const (
	EnvListen        = "SHIM_LISTEN"
	EnvStateFile     = "SHIM_STATE_FILE"
	EnvFiringDelay   = "SHIM_FIRING_DELAY"
	EnvRetryInterval = "SHIM_RETRY_INTERVAL"
	EnvMinute        = "SHIM_MINUTE"
	EnvGroups        = "SHIM_SCHEDULE_GROUPS"
	EnvRegion        = "AWS_REGION"
)

// Config is the shim's settings.
type Config struct {
	// Listen is the address the API serves on.
	Listen string
	// StateFile keeps the schedules across restarts; with none they live
	// in memory.
	StateFile string
	// FiringDelay is added to every schedule's due time. Scheduler fires
	// within 60 s of it
	// (https://docs.aws.amazon.com/scheduler/latest/UserGuide/schedule-types.html),
	// so 60s runs a stack at that worst case.
	FiringDelay time.Duration
	// RetryInterval is how long a failed send waits before it is tried
	// again.
	RetryInterval time.Duration
	// Region goes into the ARNs the shim returns.
	Region string
	// Minute is how long a minute of a rate() expression lasts, a real
	// minute when zero, so a spec can watch a recurring schedule fire
	// without waiting for one.
	Minute time.Duration
	// Groups are the schedule groups the shim serves besides the default
	// one, as a deployment creates its own; it answers any other as
	// missing.
	Groups []string
}

// FromEnv reads the configuration from getenv.
func FromEnv(getenv func(string) string) (Config, error) {
	c := Config{
		Listen:        getenv(EnvListen),
		StateFile:     getenv(EnvStateFile),
		Region:        getenv(EnvRegion),
		RetryInterval: time.Second,
	}
	if c.Listen == "" {
		c.Listen = ":9090"
	}
	if c.Region == "" {
		c.Region = "us-east-1"
	}
	if v := getenv(EnvGroups); v != "" {
		for g := range strings.SplitSeq(v, ",") {
			if !name.MatchString(g) {
				return Config{}, fmt.Errorf("%s=%q is not a comma-separated list of schedule group names", EnvGroups, v)
			}
			c.Groups = append(c.Groups, g)
		}
	}
	for _, d := range []struct {
		env string
		to  *time.Duration
	}{{EnvFiringDelay, &c.FiringDelay}, {EnvRetryInterval, &c.RetryInterval}, {EnvMinute, &c.Minute}} {
		v := getenv(d.env)
		if v == "" {
			continue
		}
		parsed, err := time.ParseDuration(v)
		if err != nil || parsed < 0 {
			return Config{}, fmt.Errorf("%s=%q is not a non-negative duration such as 60s", d.env, v)
		}
		*d.to = parsed
	}
	return c, nil
}
