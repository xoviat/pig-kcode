package pi_subagents

import (
	"crypto/rand"
	"fmt"
	"path/filepath"
)

// uuidV4 returns a random RFC 4122 version-4 session identifier.
func uuidV4() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// sessionFile locates a pinned child's transcript in dir.
func sessionFile(dir, id string) string {
	files, _ := filepath.Glob(filepath.Join(dir, "*_"+id+".jsonl"))
	if len(files) == 0 {
		return ""
	}
	return files[len(files)-1]
}
