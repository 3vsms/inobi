package connector

import (
	"fmt"
	"io"
	"log/slog"
	"os"

	"gopkg.in/natefinch/lumberjack.v2"
)

type AppendingFileSink struct {
	fileName string
	in       chan any
	done     chan struct{}

	opts options
}

// NewAppendingFileSink returns a new FileSink connector.
func NewAppendingFileSink(fileName string, opts ...Opt) *AppendingFileSink {
	fileSink := &AppendingFileSink{
		fileName: fileName,
		in:       make(chan any),
		done:     make(chan struct{}),
		opts:     makeDefaultOptions(),
	}

	for _, opt := range opts {
		opt(&fileSink.opts)
	}

	go fileSink.process()

	return fileSink
}

func (fs *AppendingFileSink) openWriter() (io.WriteCloser, error) {
	if r := fs.opts.rotation; r != nil {
		return &lumberjack.Logger{
			Filename:   fs.fileName,
			MaxSize:    r.maxSizeMB,
			MaxBackups: r.maxFiles,
			Compress:   r.compress,
		}, nil
	}
	return os.OpenFile(fs.fileName, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
}

// process reads data from the input channel and writes it to the file.
func (fs *AppendingFileSink) process() {
	defer close(fs.done)

	writer, err := fs.openWriter()
	if err != nil {
		fs.opts.logger.Error("failed to open file",
			slog.String("name", fs.fileName),
			slog.Any("error", err))
		fs.opts.ctxCancel()
		drainChan(fs.in)
		return
	}

	defer func() {
		if err := writer.Close(); err != nil {
			fs.opts.logger.Error("failed to close file",
				slog.String("name", fs.fileName),
				slog.Any("error", err))
		}
	}()

	for element := range fs.in {
		var stringElement string
		switch v := element.(type) {
		case string:
			stringElement = v
		case []byte:
			stringElement = string(v)
		case fmt.Stringer:
			stringElement = v.String()
		default:
			fs.opts.logger.Warn("discarded stream element",
				slog.String("type", fmt.Sprintf("%T", v)))
			continue
		}

		if err := fs.opts.retryFunc(fs.opts.ctx, func() error {
			_, err := io.WriteString(writer, stringElement+"\n")
			return err
		}); err != nil {
			fs.opts.logger.Error("failed to write to file",
				slog.String("name", fs.fileName),
				slog.Any("error", err))
			fs.opts.ctxCancel()
			drainChan(fs.in)
		}
	}
}

func drainChan(ch <-chan any) {
	if ch == nil {
		return
	}
	for {
		_, ok := <-ch
		if !ok {
			break
		}
	}
}

// In returns the input channel of the FileSink connector.
func (fs *AppendingFileSink) In() chan<- any {
	return fs.in
}

// AwaitCompletion blocks until the FileSink has completed processing and
// flushing all data to the file.
func (fs *AppendingFileSink) AwaitCompletion() {
	<-fs.done
}
