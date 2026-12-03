package connector

import (
	"github.com/3vsms/inobi/internal/streams"
)

type BufferMode string

const (
	BufferBlock BufferMode = "block"
	BufferDrop  BufferMode = "drop"
)

type BufferFlow struct {
	in   chan any
	out  chan any
	size int
	mode BufferMode
	opts options
}

var _ streams.Flow = (*BufferFlow)(nil)

func NewBufferFlow(size int, mode BufferMode, opts ...Opt) *BufferFlow {
	bf := &BufferFlow{
		in:   make(chan any),
		out:  make(chan any),
		size: size,
		mode: mode,
		opts: makeDefaultOptions(),
	}
	for _, opt := range opts {
		opt(&bf.opts)
	}
	go bf.stream()
	return bf
}

func (bf *BufferFlow) stream() {
	buf := make(chan any, bf.size)
	done := make(chan struct{})

	go bf.drain(buf, done)

	if bf.mode == BufferDrop {
		bf.streamDrop(buf)
	} else {
		bf.streamBlock(buf)
	}

	close(buf)
	<-done
}

func (bf *BufferFlow) streamDrop(buf chan any) {
	for element := range bf.in {
		for sent := false; !sent; {
			select {
			case buf <- element:
				sent = true
			default:
				select {
				case <-buf:
					if bf.opts.droppedCounter != nil {
						bf.opts.droppedCounter.Inc()
					}
				default:
				}
			}
		}
	}
}

func (bf *BufferFlow) streamBlock(buf chan any) {
	full := false
	for element := range bf.in {
		if !full && len(buf) == bf.size {
			full = true
			bf.opts.logger.Warn("buffer full, blocking pipeline")
		}
		buf <- element
		if full && len(buf) < bf.size {
			full = false
		}
	}
}

func (bf *BufferFlow) drain(buf <-chan any, done chan<- struct{}) {
	defer close(done)
	for elem := range buf {
		select {
		case bf.out <- elem:
		case <-bf.opts.ctx.Done():
			close(bf.out)
			discarded := 1
			for range buf {
				discarded++
			}
			bf.opts.logger.Warn("buffer flush aborted", "discarded", discarded)
			return
		}
	}
	close(bf.out)
}

func (bf *BufferFlow) In() chan<- any {
	return bf.in
}

func (bf *BufferFlow) Out() <-chan any {
	return bf.out
}

func (bf *BufferFlow) Via(flow streams.Flow) streams.Flow {
	go bf.transmit(flow)
	return flow
}

func (bf *BufferFlow) To(sink streams.Sink) {
	bf.transmit(sink)
	sink.AwaitCompletion()
}

func (bf *BufferFlow) transmit(inlet streams.Inlet) {
	for element := range bf.Out() {
		inlet.In() <- element
	}
	close(inlet.In())
}
