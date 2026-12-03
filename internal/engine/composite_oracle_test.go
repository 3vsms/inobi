package engine

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/3vsms/inobi/internal/state"
)

type etCompositeCase struct {
	partCount int
	ordered   bool
	timespan  time.Duration
	lateness  time.Duration
	events    []etCompositeEvent
}

type etCompositeEvent struct {
	partIdx int
	ts      time.Time
}

func (c etCompositeCase) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "parts=%d ordered=%v timespan=%s lateness=%s events=", c.partCount, c.ordered, c.timespan, c.lateness)
	for _, e := range c.events {
		fmt.Fprintf(&b, " %d@%d", e.partIdx, e.ts.Unix())
	}
	return b.String()
}

// etCompositeOracle keeps every accepted event and tries every combination.
type etCompositeOracle struct {
	c      etCompositeCase
	maxTS  time.Time
	events [][]state.CompositeItem
}

func (o *etCompositeOracle) step(partIdx int, ts time.Time, id string) (match, late bool) {
	if o.events == nil {
		o.events = make([][]state.CompositeItem, o.c.partCount)
	}
	if !o.maxTS.IsZero() && ts.Before(o.maxTS.Add(-o.c.lateness)) {
		return false, true
	}
	if ts.After(o.maxTS) {
		o.maxTS = ts
	}
	o.events[partIdx] = append(o.events[partIdx], state.CompositeItem{Timestamp: ts, Event: map[string]any{"id": id}})

	chosen := make([]time.Time, o.c.partCount)
	chosen[partIdx] = ts
	var try func(i int) bool
	try = func(i int) bool {
		if i == o.c.partCount {
			return o.valid(chosen)
		}
		if i == partIdx {
			return try(i + 1)
		}
		for _, it := range o.events[i] {
			chosen[i] = it.Timestamp
			if try(i + 1) {
				return true
			}
		}
		return false
	}
	if try(0) {
		o.events, o.maxTS = nil, time.Time{}
		return true, false
	}
	return false, false
}

func (o *etCompositeOracle) valid(ts []time.Time) bool {
	minTS, maxTS := ts[0], ts[0]
	for i, t := range ts {
		if o.c.ordered && i > 0 && t.Before(ts[i-1]) {
			return false
		}
		if t.Before(minTS) {
			minTS = t
		}
		if t.After(maxTS) {
			maxTS = t
		}
	}
	return maxTS.Sub(minTS) <= o.c.timespan
}

func (o *etCompositeOracle) has(partIdx int, it state.CompositeItem) bool {
	return slices.ContainsFunc(o.events[partIdx], func(e state.CompositeItem) bool {
		return e.Event["id"] == it.Event["id"] && e.Timestamp.Equal(it.Timestamp)
	})
}

// checkETComposite runs c through stepETComposite and the oracle and reports
// the first difference. The state goes through JSON after every step, as it
// would when flushed and reloaded.
func checkETComposite(c etCompositeCase) error {
	o := &etCompositeOracle{c: c}
	var st state.ETCompositeState
	for n, e := range c.events {
		er := newETCompositeRule(e.partIdx, c.partCount, c.timespan, c.lateness, time.Hour, c.ordered)
		id := strconv.Itoa(n)
		var before [][]state.CompositeItem
		if o.events != nil {
			before = make([][]state.CompositeItem, len(o.events))
			for i := range o.events {
				before[i] = slices.Clone(o.events[i])
			}
		}

		result, late, update := stepETComposite(&st, er, e.ts, map[string]any{"id": id})
		wantMatch, wantLate := o.step(e.partIdx, e.ts, id)

		if late != wantLate {
			return fmt.Errorf("event %d: late=%v, want %v", n, late, wantLate)
		}
		if (result != nil) != wantMatch {
			return fmt.Errorf("event %d: match=%v, want %v", n, result != nil, wantMatch)
		}
		if result != nil {
			check := &etCompositeOracle{c: c, events: before}
			if check.events == nil {
				check.events = make([][]state.CompositeItem, c.partCount)
			}
			check.events[e.partIdx] = append(check.events[e.partIdx], state.CompositeItem{Timestamp: e.ts, Event: map[string]any{"id": id}})
			ts := make([]time.Time, len(result))
			for i, it := range result {
				ts[i] = it.Timestamp
				if !check.has(i, it) {
					return fmt.Errorf("event %d: part %d of the match is %v, not an accepted event", n, i, it)
				}
			}
			if result[e.partIdx].Event["id"] != id {
				return fmt.Errorf("event %d: match does not include the new event", n)
			}
			if !check.valid(ts) {
				return fmt.Errorf("event %d: invalid match %v", n, ts)
			}
		}

		switch update {
		case state.CompositeClear:
			st = state.ETCompositeState{}
		case state.CompositeWrite:
			data, err := json.Marshal(st)
			if err != nil {
				return err
			}
			st = state.ETCompositeState{}
			if err := json.Unmarshal(data, &st); err != nil {
				return err
			}
		default:
		}
	}
	return nil
}

func randomETCompositeCase(r *rand.Rand) etCompositeCase {
	c := etCompositeCase{
		partCount: 2 + r.IntN(3),
		ordered:   r.IntN(2) == 0,
		timespan:  time.Duration(1+r.IntN(8)) * time.Second,
	}
	if r.IntN(3) > 0 {
		c.lateness = time.Duration(r.IntN(8)) * time.Second
	}
	clock := 1000
	maxJitter := int(c.lateness/time.Second) + 3
	for range 1 + r.IntN(60) {
		clock += r.IntN(3)
		ts := clock
		if r.IntN(2) == 0 {
			ts -= r.IntN(maxJitter)
		}
		c.events = append(c.events, etCompositeEvent{partIdx: r.IntN(c.partCount), ts: time.Unix(int64(ts), 0)})
	}
	return c
}

func TestETCompositeMatchesOracle(t *testing.T) {
	t.Parallel()
	n := 20_000
	if testing.Short() {
		n = 2_000
	}
	for seed := range uint64(n) {
		c := randomETCompositeCase(rand.New(rand.NewPCG(seed, 0))) //nolint:gosec // test data
		if err := checkETComposite(c); err != nil {
			t.Fatalf("seed %d: %v\n%s", seed, err, c)
		}
	}
}

// Each byte pair is one event: part, then time step and jitter.
func FuzzETComposite(f *testing.F) {
	f.Add(uint8(2), true, uint8(10), uint8(0), []byte{0, 1, 2, 3, 1, 5, 2, 4, 1, 1, 3, 1})
	f.Add(uint8(3), false, uint8(5), uint8(4), []byte{1, 0x52, 2, 0x13, 2, 0x50, 0, 0x01})
	f.Fuzz(func(t *testing.T, parts uint8, ordered bool, span, lateness uint8, data []byte) {
		c := etCompositeCase{
			partCount: 2 + int(parts%4),
			ordered:   ordered,
			timespan:  time.Duration(span%30) * time.Second,
			lateness:  time.Duration(lateness%30) * time.Second,
		}
		clock := 1000
		for i := 0; i+1 < len(data) && len(c.events) < 80; i += 2 {
			clock += int(data[i+1] & 0x0f)
			ts := clock - int(data[i+1]>>4)*3
			c.events = append(c.events, etCompositeEvent{partIdx: int(data[i]) % c.partCount, ts: time.Unix(int64(ts), 0)})
		}
		if err := checkETComposite(c); err != nil {
			t.Fatalf("%v\n%s", err, c)
		}
	})
}
