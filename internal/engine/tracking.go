package engine

import (
	"github.com/3vsms/inobi/internal/ack"
	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
)

type tracked interface {
	handle() *ack.Handle
}

type trackable[R any] interface {
	*R
	setHandle(h *ack.Handle)
}

func (e event) handle() *ack.Handle            { return e.ack }
func (e *event) setHandle(h *ack.Handle)       { e.ack = h }
func (a alert) handle() *ack.Handle            { return a.ack }
func (m sinkMessage) handle() *ack.Handle      { return m.ack }
func (m *sinkMessage) setHandle(h *ack.Handle) { m.ack = h }

func (m sinkMessage) id() string {
	switch {
	case m.Alert != nil:
		return m.Alert.ID
	case m.RiskEvent != nil:
		return m.RiskEvent.ID
	default:
		return ""
	}
}

func trackedFlatMap[T tracked, R any, PR trackable[R]](fn func(T) []R, parallelism int) streams.Flow {
	return flow.NewFlatMap(func(in T) []R {
		out := fn(in)
		if h := in.handle(); h != nil {
			for i := range out {
				PR(&out[i]).setHandle(h)
			}
			h.Fork(len(out))
		}
		return out
	}, parallelism)
}

func release(element any) {
	if t, ok := element.(tracked); ok {
		t.handle().Done()
	}
}

// fanOut is flow.FanOut for tracked elements.
func fanOut(outlet streams.Outlet, magnitude int) ([]streams.Flow, <-chan struct{}) {
	done := make(chan struct{})
	out := make([]streams.Flow, magnitude)
	for i := range magnitude {
		out[i] = flow.NewPassThrough()
	}
	go func() {
		for element := range outlet.Out() {
			if t, ok := element.(tracked); ok {
				t.handle().Fork(magnitude)
			}
			for _, f := range out {
				f.In() <- element
			}
		}
		for _, f := range out {
			close(f.In())
		}
		close(done)
	}()
	return out, done
}
