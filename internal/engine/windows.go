package engine

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/tidwall/gjson"

	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/connector"
	"github.com/3vsms/inobi/internal/ruleset"
	"github.com/3vsms/inobi/internal/state"
)

// aggWindow is an aggregation rule's window checkpointed.
type aggWindow struct {
	rule    *engineRule
	window  *connector.Window[event]
	tracker *ack.Tracker

	mu        sync.Mutex
	delivered int64
	advanced  chan struct{}

	lastMeta *connector.WindowMeta
}

func newAggWindow(rule *engineRule) *aggWindow {
	aw := &aggWindow{rule: rule, advanced: make(chan struct{})}
	aw.tracker = ack.NewTracker("window/"+ruleLabel(rule.id), aw.deliveredUpTo)
	return aw
}

func (aw *aggWindow) deliveredUpTo(next int64) {
	aw.mu.Lock()
	defer aw.mu.Unlock()
	aw.delivered = next
	close(aw.advanced)
	aw.advanced = make(chan struct{})
}

func (aw *aggWindow) awaitDelivered(ctx context.Context, n int64) error {
	for {
		aw.mu.Lock()
		delivered, advanced := aw.delivered, aw.advanced
		aw.mu.Unlock()
		if delivered >= n {
			return nil
		}
		select {
		case <-advanced:
		case <-ctx.Done():
			return fmt.Errorf("%d outputs of aggregation rule %d undelivered: %w", n-delivered, aw.rule.id, ctx.Err())
		}
	}
}

func admitWindow(e event) event {
	e.ack.Done()
	e.ack = nil
	return e
}

type windowMeta struct {
	Size      time.Duration        `json:"size"`
	Slide     time.Duration        `json:"slide"`
	EventTime bool                 `json:"event_time"`
	Window    connector.WindowMeta `json:"window"`
}

func (aw *aggWindow) meta(m connector.WindowMeta) windowMeta {
	return windowMeta{Size: aw.rule.timespan, Slide: aw.rule.slide, EventTime: aw.rule.eventTime != nil, Window: m}
}

func (de *DetectionEngine) restoreWindows(rules map[ruleset.RuleID]*engineRule) (
	map[ruleset.RuleID]*connector.WindowState[event], error) {
	saved, err := de.state.Windows().Rules()
	if err != nil {
		return nil, fmt.Errorf("listing saved windows: %w", err)
	}
	restored := make(map[ruleset.RuleID]*connector.WindowState[event])
	for _, rid := range saved {
		rule := rules[rid]
		var st *connector.WindowState[event]
		if rule != nil {
			if st, err = de.loadWindow(rule); err != nil {
				return nil, err
			}
		}
		if st == nil {
			de.Logger.Info("discarding saved aggregation window: the rule changed", "rule_id", rid)
			if err := de.state.Windows().Delete(rid); err != nil {
				return nil, fmt.Errorf("deleting saved window of rule %d: %w", rid, err)
			}
			continue
		}
		restored[rid] = st
		de.Logger.Info("aggregation window restored", "rule_id", rid, "events", st.Len())
	}
	return restored, nil
}

func (de *DetectionEngine) loadWindow(rule *engineRule) (*connector.WindowState[event], error) {
	rawMeta, chunks, err := de.state.Windows().Load(rule.id)
	if err != nil {
		return nil, err
	}
	var m windowMeta
	if rawMeta == nil {
		return nil, nil //nolint:nilnil
	}
	if jsonErr := json.Unmarshal(rawMeta, &m); jsonErr != nil {
		return nil, nil //nolint:nilnil,nilerr
	}
	if want := (&aggWindow{rule: rule}).meta(m.Window); m != want {
		return nil, nil //nolint:nilnil
	}
	st := &connector.WindowState[event]{Meta: m.Window, Chunks: make([]connector.WindowChunk[event], 0, len(chunks))}
	for _, c := range chunks {
		groups, err := decodeWindowChunk(c.Data, rule)
		if err != nil {
			return nil, fmt.Errorf("window of rule %d, pane %d: %w", rule.id, c.Pane, err)
		}
		st.Chunks = append(st.Chunks, connector.WindowChunk[event]{Pane: c.Pane, Chunk: c.Chunk, Groups: groups})
	}
	slices.SortFunc(st.Chunks, func(a, b connector.WindowChunk[event]) int {
		return cmp.Or(cmp.Compare(a.Pane, b.Pane), cmp.Compare(a.Chunk, b.Chunk))
	})
	return st, nil
}

func encodeWindowChunk(dst []byte, groups []connector.WindowGroup[event]) ([]byte, error) {
	for _, g := range groups {
		dst = binary.AppendUvarint(dst, uint64(len(g.Group)))
		dst = append(dst, g.Group...)
		dst = binary.AppendUvarint(dst, uint64(len(g.Elems)))
		for _, e := range g.Elems {
			raw := e.Elem.raw
			if raw == "" {
				data, err := json.Marshal(e.Elem.data)
				if err != nil {
					return nil, err
				}
				raw = string(data)
			}
			dst = binary.AppendVarint(dst, e.Time)
			dst = binary.AppendUvarint(dst, uint64(len(e.Elem.scope)))
			dst = append(dst, e.Elem.scope...)
			dst = binary.AppendUvarint(dst, uint64(len(raw)))
			dst = append(dst, raw...)
		}
	}
	return dst, nil
}

var errBadChunk = errors.New("malformed window chunk")

func decodeWindowChunk(b []byte, rule *engineRule) ([]connector.WindowGroup[event], error) {
	uvarint := func() (uint64, bool) {
		n, k := binary.Uvarint(b)
		if k <= 0 {
			return 0, false
		}
		b = b[k:]
		return n, true
	}
	field := func() (string, bool) {
		n, ok := uvarint()
		if !ok || n > uint64(len(b)) {
			return "", false
		}
		f := string(b[:n])
		b = b[n:]
		return f, true
	}
	var groups []connector.WindowGroup[event]
	for len(b) > 0 {
		key, ok1 := field()
		n, ok2 := uvarint()
		if !ok1 || !ok2 || n > uint64(len(b)) {
			return nil, errBadChunk
		}
		g := connector.WindowGroup[event]{Group: key, Elems: make([]connector.Timed[event], 0, n)}
		for range n {
			t, k := binary.Varint(b)
			if k <= 0 {
				return nil, errBadChunk
			}
			b = b[k:]
			scope, ok1 := field()
			raw, ok2 := field()
			if !ok1 || !ok2 {
				return nil, errBadChunk
			}
			m, ok := gjson.Parse(raw).Value().(map[string]any)
			if !ok {
				return nil, errBadChunk
			}
			g.Elems = append(g.Elems, connector.Timed[event]{
				Elem: event{data: m, raw: raw, scope: scope, rule: rule}, Time: t})
		}
		groups = append(groups, g)
	}
	return groups, nil
}

type windowSnap struct {
	aw   *aggWindow
	snap connector.WindowSnapshot[event]
}

func holdWindows(ctx context.Context, windows []*aggWindow) (snaps []windowSnap, release func(), err error) {
	releases := make([]func(), 0, len(windows))
	release = func() {
		for _, r := range releases {
			r()
		}
	}
	snaps = make([]windowSnap, 0, len(windows))
	for _, aw := range windows {
		snap, r, err := aw.window.Hold(ctx)
		releases = append(releases, r)
		if err != nil {
			return snaps, release, fmt.Errorf("snapshot of aggregation rule %d: %w", aw.rule.id, err)
		}
		snaps = append(snaps, windowSnap{aw: aw, snap: snap})
	}
	return snaps, release, nil
}

func awaitOutputs(ctx context.Context, snaps []windowSnap) error {
	for _, s := range snaps {
		if err := s.aw.awaitDelivered(ctx, s.snap.Emitted); err != nil {
			return err
		}
	}
	return nil
}

func windowChanges(pending, snaps []windowSnap) state.Changes {
	all := append(slices.Clip(pending), snaps...)
	count := 0
	for _, s := range all {
		count += len(s.snap.Added) + len(s.snap.Dropped)
		if s.aw.lastMeta == nil || *s.aw.lastMeta != s.snap.Meta {
			count++
		}
	}
	if count == 0 {
		return state.Changes{}
	}
	return state.Changes{Count: count, Encode: func() ([]state.Change, error) { return encodeWindowChanges(all) }}
}

func encodeWindowChanges(all []windowSnap) ([]state.Change, error) {
	var (
		changes []state.Change
		index   = map[string]int{}
		set     = func(c state.Change) {
			if i, ok := index[string(c.Key)]; ok {
				changes[i] = c
				return
			}
			index[string(c.Key)] = len(changes)
			changes = append(changes, c)
		}
		chunks []*state.Change
		groups [][]connector.WindowGroup[event]
	)
	for _, s := range all {
		rid := s.aw.rule.id
		for _, c := range s.snap.Added {
			set(state.Change{Key: state.WindowChunkKey(rid, c.Pane, c.Chunk)})
			groups = append(groups, c.Groups)
		}
		for _, d := range s.snap.Dropped {
			for i := range d.Chunks {
				set(state.Change{Key: state.WindowChunkKey(rid, d.Pane, i), Delete: true})
			}
		}
		meta, err := json.Marshal(s.aw.meta(s.snap.Meta))
		if err != nil {
			return nil, err
		}
		set(state.Change{Key: state.WindowMetaKey(rid), Value: meta})
	}

	for _, s := range all {
		for _, c := range s.snap.Added {
			chunks = append(chunks, &changes[index[string(state.WindowChunkKey(s.aw.rule.id, c.Pane, c.Chunk))]])
		}
	}
	if err := encodeChunks(chunks, groups); err != nil {
		return nil, err
	}
	for _, s := range all {
		m := s.snap.Meta
		s.aw.lastMeta = &m
	}
	return changes, nil
}

func encodeChunks(chunks []*state.Change, groups [][]connector.WindowGroup[event]) error {
	workers := min(runtime.GOMAXPROCS(0), len(chunks))
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := w; i < len(chunks); i += workers {
				if chunks[i].Delete {
					continue
				}
				chunks[i].Value, errs[w] = encodeWindowChunk(nil, groups[i])
				if errs[w] != nil {
					return
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}
