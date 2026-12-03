package gateway

import (
	"fmt"
	"strconv"
	"strings"
)

// The environment variables FromEnv reads.
const (
	EnvListen = "SHIM_LISTEN"
	// EnvFunctions lists the functions running under the emulator, each
	// with its replica count, as "edge=8,api=2".
	EnvFunctions = "FUNCTIONS"
	// EnvFunctionURL is a replica's invoke URL, where {function} stands
	// for the function's name and {n} for the replica's number, 1 to its
	// count, as Compose numbers a service's containers.
	EnvFunctionURL = "FUNCTION_URL"
)

// Config is the shim's settings.
type Config struct {
	Listen string
	// FunctionURLs are each function's replicas' invoke URLs.
	FunctionURLs map[string][]string
}

// FromEnv reads a Config from the environment variables above. SHIM_LISTEN
// defaults to :8080.
func FromEnv(getenv func(string) string) (Config, error) {
	c := Config{Listen: getenv(EnvListen), FunctionURLs: map[string][]string{}}
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	list := strings.TrimSpace(getenv(EnvFunctions))
	if list == "" {
		return c, nil
	}
	tmpl := getenv(EnvFunctionURL)
	if !strings.Contains(tmpl, "{function}") || !strings.Contains(tmpl, "{n}") {
		return c, fmt.Errorf("%s must hold {function} and {n}, got %q", EnvFunctionURL, tmpl)
	}
	for item := range strings.SplitSeq(list, ",") {
		name, count, ok := strings.Cut(strings.TrimSpace(item), "=")
		n, err := strconv.Atoi(count)
		if !ok || name == "" || err != nil || n < 1 {
			return c, fmt.Errorf("%s: %q is not name=replicas", EnvFunctions, item)
		}
		for i := 1; i <= n; i++ {
			u := strings.ReplaceAll(tmpl, "{function}", name)
			c.FunctionURLs[name] = append(c.FunctionURLs[name], strings.ReplaceAll(u, "{n}", strconv.Itoa(i)))
		}
	}
	return c, nil
}
