package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	"github.com/3vsms/inobi/internal/ruleset"
)

const (
	idKindAlert     = "alert"
	idKindRisk      = "risk"
	idKindRiskAlert = "risk-alert"
	idKindWindow    = "window"
)

// position identifies where an event came from, the same way on every run,
// so that outputs derived from it get the same IDs when it is processed again.
func (e event) position() string {
	switch {
	case e.window != nil && e.window.id != "":
		return e.window.id
	case e.origin != "":
		return e.origin
	default:
		return e.ack.Position()
	}
}

// outputID hashes kind, rid and parts, each followed by a zero byte, and
// returns the first 16 bytes of the SHA-256 in hex.
func outputID(kind string, rid ruleset.RuleID, parts ...string) string {
	var buf [128]byte
	b := append(append(buf[:0], kind...), 0)
	b = append(strconv.AppendInt(b, int64(rid), 10), 0)
	for _, p := range parts {
		b = append(append(b, p...), 0)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}
