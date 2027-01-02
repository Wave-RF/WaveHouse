package observability

import (
	"sync"
	"time"
)

// Notices rate-limits log lines about a condition that lasts, or that a caller
// can repeat at will: one line per key per minute, so neither buries the rest
// of the log. Keys name tables and reasons, never values from a request, or
// the map would grow with them. The zero value is ready to use.
type Notices struct {
	mu   sync.Mutex
	last map[string]time.Time
}

// Due reports whether key's line may be written now, and if so counts it as
// written.
func (n *Notices) Due(key string) bool {
	now := time.Now()
	n.mu.Lock()
	defer n.mu.Unlock()
	if last, seen := n.last[key]; seen && now.Sub(last) < time.Minute {
		return false
	}
	if n.last == nil {
		n.last = make(map[string]time.Time)
	}
	n.last[key] = now
	return true
}
