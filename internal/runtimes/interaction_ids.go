package runtimes

import (
	"crypto/sha256"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const maxPreferredInteractionIDs = 4096

// InteractionIDs keeps host IDs unique across a native session's turns.
// The zero value is ready for use. Callers serialize access with the session
// lock and check for pending retransmissions before allocating a new ID.
type InteractionIDs struct {
	used   map[[sha256.Size]byte]struct{}
	prefix string
	next   uint64
}

// Allocate retains a first-use native ID when possible. Never evict old IDs:
// once the bounded digest table is full, use the reserved namespace only.
func (ids *InteractionIDs) Allocate(preferred string) string {
	if ids.used == nil {
		ids.used = make(map[[sha256.Size]byte]struct{})
		ids.prefix = uuid.NewString() + ":"
	}
	if preferred != "" && len(ids.used) < maxPreferredInteractionIDs && !strings.HasPrefix(preferred, ids.prefix) {
		key := sha256.Sum256([]byte(preferred))
		if _, seen := ids.used[key]; !seen {
			ids.used[key] = struct{}{}
			return preferred
		}
	}
	ids.next++
	return ids.prefix + strconv.FormatUint(ids.next, 36)
}
