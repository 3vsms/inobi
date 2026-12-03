package engine

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestProducesOutput(t *testing.T) {
	t.Parallel()
	withRisk := []engineRiskEntry{{}}
	tests := []struct {
		name    string
		rule    engineRule
		riskEng bool
		want    bool
	}{
		{"alerting rule", engineRule{alertEnabled: true}, false, true},
		{"silent rule", engineRule{}, false, false},
		{"silent rule with risk entries but no risk engine", engineRule{riskEntries: withRisk}, false, false},
		{"silent rule with risk entries", engineRule{riskEntries: withRisk}, true, true},
		{"silent rule without risk entries", engineRule{}, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			de := &DetectionEngine{}
			if tt.riskEng {
				de.riskEngine = &riskEngine{}
			}
			assert.Equal(t, tt.want, de.producesOutput(event{rule: &tt.rule}))
		})
	}
}
