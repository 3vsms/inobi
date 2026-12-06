package engine

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestOutputID(t *testing.T) {
	t.Parallel()
	id := outputID(idKindAlert, 7, "events/0/5")
	assert.Len(t, id, 32)
	assert.Equal(t, id, outputID(idKindAlert, 7, "events/0/5"), "deterministic")
	for _, other := range []string{
		outputID(idKindAlert, 8, "events/0/5"),
		outputID(idKindAlert, 7, "events/0/6"),
		outputID(idKindAlert, 7, "events/1/5"),
		outputID(idKindRisk, 7, "events/0/5"),
		outputID(idKindRisk, 7, "events/0/5", "0"),
		outputID(idKindAlert, 7, "events/0", "/5"),
	} {
		assert.NotEqual(t, id, other)
	}
}

func TestOutputID_Stable(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "3e304ed147b301a4b19ec892803ec621", outputID(idKindAlert, 7, "events/0/5"))
	assert.Equal(t, "ddf43321631caae549dfe9d15de0c51f", outputID(idKindRiskAlert, 7, "events/0/5", "1"))
	assert.Equal(t, "14a3291d38aa5f6d180e7bd9484105c2", outputID(idKindWindow, 12,
		strings.Repeat("g", 200), "2026-12-04T10:00:00Z", "2026-12-04T10:05:00Z"))
}
