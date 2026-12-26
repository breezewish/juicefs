package cmd

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path"
)

// run9ReadViewDenyHeader carries the paths below the file root that this
// request may see but not read, as a base64url JSON array. The answer repeats
// it: a reader that does not know the header would read them, so the gateway
// refuses an answer without it.
const run9ReadViewDenyHeader = "X-Run9-File-Deny"

// parseRun9ReadViewDeny returns the denied paths as places below
// filesystemRoot, the resolved file root.
func parseRun9ReadViewDeny(value string, filesystemRoot string) (map[string]bool, error) {
	if value == "" {
		return nil, nil
	}
	var deny []string
	encoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || json.Unmarshal(encoded, &deny) != nil {
		return nil, fmt.Errorf("denied paths must be a base64url JSON array")
	}
	denied := make(map[string]bool, len(deny))
	for _, listed := range deny {
		denied[path.Join(filesystemRoot, listed)] = true
	}
	return denied, nil
}
