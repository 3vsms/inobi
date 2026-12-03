package ruleset

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateField(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		field   string
		wantErr string
	}{
		{"valid simple", "src_ip", ""},
		{"valid dotted", "user.name", ""},
		{"valid deeply nested", "a.b.c.d", ""},
		{"empty", "", "cannot be empty"},
		{"double dot", "user..name", "cannot contain \"..\""},
		{"leading dot", ".user", "cannot start with \".\""},
		{"trailing dot", "user.", "cannot end with \".\""},
		{"only dots", "...", "cannot contain \"..\""},
		{"single dot", ".", "cannot start with \".\""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateField(tt.field, "test_field")
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateEventDtx(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		dtx     EventDtx
		wantErr string
	}{
		{
			name:    "valid minimal",
			dtx:     EventDtx{Match: "true"},
			wantErr: "",
		},
		{
			name:    "missing match",
			dtx:     EventDtx{},
			wantErr: "validate:",
		},
		{
			name:    "valid with timeout",
			dtx:     EventDtx{Match: "true", Timeout: 5 * time.Minute, RawTimeoutBy: []string{"user.name"}},
			wantErr: "",
		},
		{
			name:    "negative timeout",
			dtx:     EventDtx{Match: "true", Timeout: -1 * time.Second},
			wantErr: "timeout must be positive",
		},
		{
			name:    "timeout without timeout_by",
			dtx:     EventDtx{Match: "true", Timeout: 5 * time.Minute},
			wantErr: "timeout_by must be defined",
		},
		{
			name:    "timeout_by without timeout",
			dtx:     EventDtx{Match: "true", RawTimeoutBy: []string{"user.name"}},
			wantErr: "timeout_by cannot be defined if timeout is not used",
		},
		{
			name:    "emit_suppressed without timeout",
			dtx:     EventDtx{Match: "true", EmitSuppressed: true},
			wantErr: "emit_suppressed cannot be enabled if timeout is not used",
		},
		{
			name:    "valid emit_suppressed with timeout",
			dtx:     EventDtx{Match: "true", Timeout: 5 * time.Minute, RawTimeoutBy: []string{"src_ip"}, EmitSuppressed: true},
			wantErr: "",
		},
		{
			name:    "invalid timeout_by field",
			dtx:     EventDtx{Match: "true", Timeout: 5 * time.Minute, RawTimeoutBy: []string{"..bad"}},
			wantErr: "cannot contain",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateEventDtx(&tt.dtx)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateAggDtx(t *testing.T) {
	t.Parallel()
	validBase := func() AggDtx {
		return AggDtx{
			Match:       "true",
			Aggregation: "len(events) > 5",
			RawGroupBy:  []string{"src_ip"},
			Timespan:    5 * time.Minute,
		}
	}

	tests := []struct {
		name    string
		modify  func(*AggDtx)
		wantErr string
	}{
		{
			name:    "valid minimal",
			modify:  func(_ *AggDtx) {},
			wantErr: "",
		},
		{
			name:    "missing match",
			modify:  func(d *AggDtx) { d.Match = "" },
			wantErr: "validate:",
		},
		{
			name:    "missing aggregation",
			modify:  func(d *AggDtx) { d.Aggregation = "" },
			wantErr: "validate:",
		},
		{
			name:    "missing group_by",
			modify:  func(d *AggDtx) { d.RawGroupBy = nil },
			wantErr: "validate:",
		},
		{
			name:    "missing timespan",
			modify:  func(d *AggDtx) { d.Timespan = 0 },
			wantErr: "validate:",
		},
		{
			name:    "negative timespan",
			modify:  func(d *AggDtx) { d.Timespan = -1 },
			wantErr: "timespan must be positive",
		},
		{
			name:    "negative timeout",
			modify:  func(d *AggDtx) { d.Timeout = -1 },
			wantErr: "timeout must be positive",
		},
		{
			name:    "negative slide",
			modify:  func(d *AggDtx) { d.Slide = -1 },
			wantErr: "slide must be positive",
		},
		{
			name:    "slide exceeds timespan",
			modify:  func(d *AggDtx) { d.Slide = 10 * time.Minute },
			wantErr: "slide cannot exceed timespan",
		},
		{
			name:    "slide equals timespan is valid",
			modify:  func(d *AggDtx) { d.Slide = 5 * time.Minute },
			wantErr: "",
		},
		{
			name: "event_time missing field",
			modify: func(d *AggDtx) {
				d.EventTime = &EventTime{Layout: "2006-01-02", AllowedLateness: time.Minute}
			},
			wantErr: "validate:",
		},
		{
			name: "event_time missing layout",
			modify: func(d *AggDtx) {
				d.EventTime = &EventTime{RawField: "ts", AllowedLateness: time.Minute}
			},
			wantErr: "validate:",
		},
		{
			name: "event_time allowed_lateness exceeds timespan",
			modify: func(d *AggDtx) {
				d.EventTime = &EventTime{
					RawField: "ts", Layout: "2006-01-02",
					AllowedLateness: 10 * time.Minute,
				}
			},
			wantErr: "allowed_lateness cannot exceed timespan",
		},
		{
			name: "event_time negative allowed_lateness",
			modify: func(d *AggDtx) {
				d.EventTime = &EventTime{
					RawField: "ts", Layout: "2006-01-02",
					AllowedLateness: -1,
				}
			},
			wantErr: "allowed_lateness must be positive",
		},
		{
			name: "event_time invalid field",
			modify: func(d *AggDtx) {
				d.EventTime = &EventTime{
					RawField: "..bad", Layout: "2006-01-02",
					AllowedLateness: time.Minute,
				}
			},
			wantErr: "cannot contain",
		},
		{
			name:    "invalid group_by field",
			modify:  func(d *AggDtx) { d.RawGroupBy = []string{".leading_dot"} },
			wantErr: "cannot start with",
		},
		{
			name: "emit_suppressed without timeout",
			modify: func(d *AggDtx) {
				d.EmitSuppressed = true
			},
			wantErr: "emit_suppressed cannot be enabled if timeout is not used",
		},
		{
			name: "emit_suppressed with timeout is valid",
			modify: func(d *AggDtx) {
				d.EmitSuppressed = true
				d.Timeout = time.Minute
			},
			wantErr: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dtx := validBase()
			tt.modify(&dtx)
			err := validateAggDtx(&dtx)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateCompositeDtx(t *testing.T) {
	t.Parallel()
	validBase := func() CompositeDtx {
		return CompositeDtx{
			Timespan: 5 * time.Minute,
			Parts: []Part{
				{Name: "partA", Rule: 200, RawGroupBy: []string{"user.name"}},
				{Name: "partB", Rule: 201, RawGroupBy: []string{"user.name"}},
			},
		}
	}

	tests := []struct {
		name    string
		modify  func(*CompositeDtx)
		wantErr string
	}{
		{
			name:    "valid minimal",
			modify:  func(_ *CompositeDtx) {},
			wantErr: "",
		},
		{
			name:    "valid with ordered",
			modify:  func(d *CompositeDtx) { d.Ordered = true },
			wantErr: "",
		},
		{
			name:    "missing timespan",
			modify:  func(d *CompositeDtx) { d.Timespan = 0 },
			wantErr: "validate:",
		},
		{
			name:    "only one part",
			modify:  func(d *CompositeDtx) { d.Parts = d.Parts[:1] },
			wantErr: "validate:",
		},
		{
			name: "missing group_by",
			modify: func(d *CompositeDtx) {
				d.Parts[0].RawGroupBy = nil
			},
			wantErr: "validate:",
		},
		{
			name: "missing rule reference",
			modify: func(d *CompositeDtx) {
				d.Parts[0].Rule = 0
			},
			wantErr: "validate:",
		},
		{
			name: "duplicate rule reference",
			modify: func(d *CompositeDtx) {
				d.Parts[1].Rule = 200
			},
			wantErr: "duplicate rule reference",
		},
		{
			name: "invalid group_by field",
			modify: func(d *CompositeDtx) {
				d.Parts[0].RawGroupBy = []string{"user..name"}
			},
			wantErr: "cannot contain",
		},
		{
			name: "invalid store field",
			modify: func(d *CompositeDtx) {
				d.Parts[0].RawStore = []string{".bad"}
			},
			wantErr: "cannot start with",
		},
		{
			name: "partial event_time (only one part)",
			modify: func(d *CompositeDtx) {
				d.Parts[0].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
			},
			wantErr: "all parts must define event_time, or none",
		},
		{
			name: "all event_time is valid",
			modify: func(d *CompositeDtx) {
				d.Parts[0].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
				d.Parts[1].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
			},
			wantErr: "",
		},
		{
			name: "event_time with invalid field",
			modify: func(d *CompositeDtx) {
				d.Parts[0].EventTime = &CompositeEventTime{RawField: "..bad", Layout: "2006-01-02"}
				d.Parts[1].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
			},
			wantErr: "cannot contain",
		},
		{
			name: "allowed_lateness without event_time",
			modify: func(d *CompositeDtx) {
				d.AllowedLateness = time.Minute
			},
			wantErr: "allowed_lateness cannot be defined when processing time is used",
		},
		{
			name:    "negative timeout",
			modify:  func(d *CompositeDtx) { d.Timeout = -1 },
			wantErr: "timeout must be positive",
		},
		{
			name:    "negative timespan",
			modify:  func(d *CompositeDtx) { d.Timespan = -1 },
			wantErr: "timespan must be positive",
		},
		{
			name:    "negative ttl",
			modify:  func(d *CompositeDtx) { d.TTL = -1 },
			wantErr: "ttl must be positive",
		},
		{
			name: "negative allowed_lateness",
			modify: func(d *CompositeDtx) {
				d.AllowedLateness = -1
				d.Parts[0].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
				d.Parts[1].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
			},
			wantErr: "allowed_lateness must be positive",
		},
		{
			name: "emit_suppressed without timeout",
			modify: func(d *CompositeDtx) {
				d.EmitSuppressed = true
			},
			wantErr: "emit_suppressed cannot be enabled if timeout is not used",
		},
		{
			name: "emit_suppressed with timeout is valid",
			modify: func(d *CompositeDtx) {
				d.EmitSuppressed = true
				d.Timeout = time.Minute
			},
			wantErr: "",
		},
		{
			name: "ttl less than timespan",
			modify: func(d *CompositeDtx) {
				d.TTL = time.Minute
			},
			wantErr: "ttl cannot be less than timespan",
		},
		{
			name: "ttl less than timespan plus allowed_lateness",
			modify: func(d *CompositeDtx) {
				d.AllowedLateness = 2 * time.Minute
				d.Parts[0].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
				d.Parts[1].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
				d.TTL = 6 * time.Minute // less than 5m + 2m = 7m
			},
			wantErr: "ttl cannot be less than timespan + allowed_lateness",
		},
		{
			name: "ttl equals timespan plus allowed_lateness is valid",
			modify: func(d *CompositeDtx) {
				d.AllowedLateness = 2 * time.Minute
				d.Parts[0].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
				d.Parts[1].EventTime = &CompositeEventTime{RawField: "ts", Layout: "2006-01-02"}
				d.TTL = 7 * time.Minute
			},
			wantErr: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dtx := validBase()
			tt.modify(&dtx)
			err := validateCompositeDtx(&dtx)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateDetection(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		rule    Rule
		wantErr string
	}{
		{
			name: "event type dispatches to event validation",
			rule: Rule{
				Type:     TypeEvent,
				EventDtx: &EventDtx{Match: "true"},
			},
			wantErr: "",
		},
		{
			name: "aggregation type dispatches to agg validation",
			rule: Rule{
				Type: TypeAggregation,
				AggDtx: &AggDtx{
					Match: "true", Aggregation: "len(events) > 1",
					RawGroupBy: []string{"ip"}, Timespan: time.Minute,
				},
			},
			wantErr: "",
		},
		{
			name: "composite type dispatches to composite validation",
			rule: Rule{
				Type: TypeComposite,
				CompositeDtx: &CompositeDtx{
					Timespan: time.Minute,
					Parts: []Part{
						{Name: "a", Rule: 200, RawGroupBy: []string{"ip"}},
						{Name: "b", Rule: 201, RawGroupBy: []string{"ip"}},
					},
				},
			},
			wantErr: "",
		},
		{
			name:    "unknown type",
			rule:    Rule{Type: "bogus"},
			wantErr: "unknown rule type",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateDetection(&tt.rule)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateRiskEntries(t *testing.T) {
	t.Parallel()
	compositeRule := &Rule{
		Type: TypeComposite,
		CompositeDtx: &CompositeDtx{
			Parts: []Part{
				{Name: "login", Rule: 200, RawGroupBy: []string{"ip"}},
				{Name: "access", Rule: 201, RawGroupBy: []string{"ip"}},
			},
		},
	}

	tests := []struct {
		name     string
		entries  []RiskEntry
		ruleType RuleType
		rule     *Rule
		wantErr  string
	}{
		{
			name: "valid event risk entry",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "username", Score: 10},
			},
			ruleType: TypeEvent,
			rule:     &Rule{Type: TypeEvent},
			wantErr:  "",
		},
		{
			name: "missing entity_type",
			entries: []RiskEntry{
				{RawField: "username", Score: 10},
			},
			ruleType: TypeEvent,
			rule:     &Rule{Type: TypeEvent},
			wantErr:  "risk[0]:",
		},
		{
			name: "missing field",
			entries: []RiskEntry{
				{EntityType: "user", Score: 10},
			},
			ruleType: TypeEvent,
			rule:     &Rule{Type: TypeEvent},
			wantErr:  "risk[0]:",
		},
		{
			name: "zero score",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "username", Score: 0},
			},
			ruleType: TypeEvent,
			rule:     &Rule{Type: TypeEvent},
			wantErr:  "risk[0]:",
		},
		{
			name: "invalid field format",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "..bad", Score: 10},
			},
			ruleType: TypeEvent,
			rule:     &Rule{Type: TypeEvent},
			wantErr:  "cannot contain",
		},
		{
			name: "composite risk missing part",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "username", Score: 10},
			},
			ruleType: TypeComposite,
			rule:     compositeRule,
			wantErr:  "part is required",
		},
		{
			name: "composite risk with unknown part",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "username", Score: 10, Part: "nonexistent"},
			},
			ruleType: TypeComposite,
			rule:     compositeRule,
			wantErr:  "does not match any composite part name",
		},
		{
			name: "composite risk with valid part",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "username", Score: 10, Part: "login"},
			},
			ruleType: TypeComposite,
			rule:     compositeRule,
			wantErr:  "",
		},
		{
			name: "event risk with part is invalid",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "username", Score: 10, Part: "login"},
			},
			ruleType: TypeEvent,
			rule:     &Rule{Type: TypeEvent},
			wantErr:  "part is only valid for composite rules",
		},
		{
			name: "multiple entries second has error",
			entries: []RiskEntry{
				{EntityType: "user", RawField: "username", Score: 10},
				{EntityType: "device", RawField: ".invalid", Score: 5},
			},
			ruleType: TypeEvent,
			rule:     &Rule{Type: TypeEvent},
			wantErr:  "risk[1]:",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateRiskEntries(tt.entries, tt.ruleType, tt.rule)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestNormalizeEventDtx(t *testing.T) {
	t.Parallel()
	dtx := &EventDtx{
		RawTimeoutBy: []string{"user.name", "src_ip"},
	}
	require.NoError(t, normalizeEventDtx(dtx))
	assert.Equal(t, [][]string{{"user", "name"}, {"src_ip"}}, dtx.TimeoutBy)
}

func TestNormalizeAggDtx(t *testing.T) {
	t.Parallel()
	t.Run("splits group_by fields", func(t *testing.T) {
		t.Parallel()
		dtx := &AggDtx{RawGroupBy: []string{"user.name", "src_ip"}, Timespan: time.Minute}
		require.NoError(t, normalizeAggDtx(dtx))
		assert.Equal(t, [][]string{{"user", "name"}, {"src_ip"}}, dtx.GroupBy)
	})

	t.Run("defaults slide to timespan", func(t *testing.T) {
		t.Parallel()
		dtx := &AggDtx{RawGroupBy: []string{"ip"}, Timespan: 5 * time.Minute}
		require.NoError(t, normalizeAggDtx(dtx))
		assert.Equal(t, 5*time.Minute, dtx.Slide)
	})

	t.Run("explicit slide preserved", func(t *testing.T) {
		t.Parallel()
		dtx := &AggDtx{RawGroupBy: []string{"ip"}, Timespan: 5 * time.Minute, Slide: time.Minute}
		require.NoError(t, normalizeAggDtx(dtx))
		assert.Equal(t, time.Minute, dtx.Slide)
	})

	t.Run("event_time field split", func(t *testing.T) {
		t.Parallel()
		dtx := &AggDtx{
			RawGroupBy: []string{"ip"}, Timespan: time.Minute,
			EventTime: &EventTime{RawField: "event.timestamp"},
		}
		require.NoError(t, normalizeAggDtx(dtx))
		assert.Equal(t, []string{"event", "timestamp"}, dtx.EventTime.Field)
	})
}

func TestNormalizeCompositeDtx(t *testing.T) {
	t.Parallel()
	t.Run("splits group_by and store", func(t *testing.T) {
		t.Parallel()
		dtx := &CompositeDtx{
			Timespan: time.Minute,
			Parts: []Part{
				{RawGroupBy: []string{"user.id"}, RawStore: []string{"src.ip"}},
				{RawGroupBy: []string{"user.id"}},
			},
		}
		require.NoError(t, normalizeCompositeDtx(dtx))
		assert.Equal(t, [][]string{{"user", "id"}}, dtx.Parts[0].GroupBy)
		assert.Equal(t, [][]string{{"src", "ip"}}, dtx.Parts[0].Store)
		assert.Equal(t, [][]string{{"user", "id"}}, dtx.Parts[1].GroupBy)
	})

	t.Run("defaults ttl to timespan", func(t *testing.T) {
		t.Parallel()
		dtx := &CompositeDtx{
			Timespan: 5 * time.Minute,
			Parts:    []Part{{RawGroupBy: []string{"ip"}}, {RawGroupBy: []string{"ip"}}},
		}
		require.NoError(t, normalizeCompositeDtx(dtx))
		assert.Equal(t, 5*time.Minute, dtx.TTL)
	})

	t.Run("defaults ttl to timespan plus allowed_lateness", func(t *testing.T) {
		t.Parallel()
		dtx := &CompositeDtx{
			Timespan:        5 * time.Minute,
			AllowedLateness: 2 * time.Minute,
			Parts:           []Part{{RawGroupBy: []string{"ip"}}, {RawGroupBy: []string{"ip"}}},
		}
		require.NoError(t, normalizeCompositeDtx(dtx))
		assert.Equal(t, 7*time.Minute, dtx.TTL)
	})

	t.Run("explicit ttl preserved", func(t *testing.T) {
		t.Parallel()
		dtx := &CompositeDtx{
			Timespan: 5 * time.Minute,
			TTL:      10 * time.Minute,
			Parts:    []Part{{RawGroupBy: []string{"ip"}}, {RawGroupBy: []string{"ip"}}},
		}
		require.NoError(t, normalizeCompositeDtx(dtx))
		assert.Equal(t, 10*time.Minute, dtx.TTL)
	})

	t.Run("event_time field split", func(t *testing.T) {
		t.Parallel()
		dtx := &CompositeDtx{
			Timespan: time.Minute,
			Parts: []Part{
				{RawGroupBy: []string{"ip"}, EventTime: &CompositeEventTime{RawField: "event.ts"}},
				{RawGroupBy: []string{"ip"}},
			},
		}
		require.NoError(t, normalizeCompositeDtx(dtx))
		assert.Equal(t, []string{"event", "ts"}, dtx.Parts[0].EventTime.Field)
	})
}
