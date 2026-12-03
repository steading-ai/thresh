package s3spike

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// AgentImage reads the agent environment image's tag from root's
// images/agent/TAG, which mise run image:agent writes.
func AgentImage(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, "images", "agent", "TAG"))
	if err != nil {
		return "", fmt.Errorf("the agent image isn't built (run mise run fetch, then mise run image:agent): %w", err)
	}
	return strings.TrimSpace(string(data)), nil
}
