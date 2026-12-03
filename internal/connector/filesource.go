package connector

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/3vsms/inobi/internal/streams"
	"github.com/3vsms/inobi/internal/streams/flow"
	"github.com/fsnotify/fsnotify"
)

type PositionStore interface {
	Load(id string, v any) (bool, error)
	Save(id string, v any) error
}

type StartPosition string

const (
	StartResume    StartPosition = "resume"
	StartBeginning StartPosition = "beginning"
	StartEnd       StartPosition = "end"
)

type FileSourceConfig struct {
	Path          string
	Start         StartPosition
	MaxLineLength int
	Positions     PositionStore
}

type fileID struct {
	Dev uint64 `json:"dev"`
	Ino uint64 `json:"ino"`
}

type filePosition struct {
	fileID

	Offset     int64 `json:"offset"`
	Discarding bool  `json:"discarding,omitempty"`
}

type TailingFileSource struct {
	fileName   string
	out        chan any
	start      StartPosition
	maxLine    int
	file       *os.File
	id         fileID
	watcher    *fsnotify.Watcher
	buf        []byte
	offset     int64
	lineStart  int64
	discarding bool

	positions PositionStore
	posID     string
	saved     filePosition

	opts options
}

func NewTailingFileSource(cfg FileSourceConfig, opts ...Opt) (*TailingFileSource, error) {
	if cfg.MaxLineLength <= 0 {
		cfg.MaxLineLength = DefaultMaxLineLength
	}
	fs := &TailingFileSource{
		fileName:  cfg.Path,
		out:       make(chan any),
		start:     cfg.Start,
		maxLine:   cfg.MaxLineLength,
		buf:       make([]byte, 0, min(cfg.MaxLineLength+2, 64*1024)),
		positions: cfg.Positions,
		posID:     "file:" + absPath(cfg.Path),
		opts:      makeDefaultOptions(),
	}
	for _, opt := range opts {
		opt(&fs.opts)
	}
	if fs.start != StartResume {
		fs.positions = nil
	}
	if fs.opts.onDrop == nil {
		fs.opts.onDrop = func() {}
	}
	err := fs.setupFileAndWatcher()
	if err != nil {
		close(fs.out)
		return nil, fmt.Errorf("file source: %w", err)
	}
	go fs.process()
	return fs, nil
}

func absPath(path string) string {
	if abs, err := filepath.Abs(path); err == nil {
		return abs
	}
	return path
}

func (fs *TailingFileSource) setupFileAndWatcher() error {
	var err error
	fs.file, err = openTailFile(fs.fileName)
	if err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}
	if fs.id, err = fileIdentity(fs.file); err != nil {
		if err := fs.file.Close(); err != nil {
			fs.opts.logger.Error("failed to close source file", "error", err)
		}
		return fmt.Errorf("failed to identify file: %w", err)
	}
	fs.watcher, err = fsnotify.NewWatcher()
	if err != nil {
		if err := fs.file.Close(); err != nil {
			fs.opts.logger.Error("failed to close source file", "error", err)
		}
		return fmt.Errorf("file watcher error: %w", err)
	}
	if err := fs.watcher.Add(fs.fileName); err != nil {
		if err := fs.file.Close(); err != nil {
			fs.opts.logger.Error("failed to close source file", "error", err)
		}
		if err := fs.watcher.Close(); err != nil {
			fs.opts.logger.Error("failed to close source watcher", "error", err)
		}
		return fmt.Errorf("file watcher error: %w", err)
	}
	return nil
}

func (fs *TailingFileSource) process() {
	defer close(fs.out)
	defer fs.cleanup()
	defer fs.savePosition()
	if err := fs.setStartingPosition(); err != nil {
		fs.opts.logger.Error("file source: failed to get starting offset", "error", err)
		return
	}
	if err := fs.readNewLines(); err != nil {
		fs.opts.logger.Error("file source: file reading error", "error", err)
		return
	}
	if err := fs.eventLoop(); err != nil {
		fs.opts.logger.Error("file source: event loop failed", "error", err)
	}
}

func (fs *TailingFileSource) setStartingPosition() error {
	if fs.start == StartEnd {
		fInfo, err := fs.file.Stat()
		if err != nil {
			return err
		}
		fs.offset = fInfo.Size()
		return nil
	}
	pos, err := fs.loadPosition()
	if err != nil {
		return err
	}
	fs.offset, fs.discarding = pos.Offset, pos.Discarding
	return nil
}

func (fs *TailingFileSource) loadPosition() (filePosition, error) {
	start := filePosition{fileID: fs.id}
	if fs.positions == nil {
		return start, nil
	}
	var pos filePosition
	found, err := fs.positions.Load(fs.posID, &pos)
	if err != nil {
		fs.opts.logger.Error("file source: failed to load saved position, reading from the start", "error", err)
		return start, nil
	}
	if !found {
		return start, nil
	}
	if pos.fileID != fs.id {
		fs.opts.logger.Info("file source: file was replaced since last run, reading it from the start")
		return start, nil
	}
	fInfo, err := fs.file.Stat()
	if err != nil {
		return start, err
	}
	if fInfo.Size() < pos.Offset {
		fs.opts.logger.Info("file source: file was truncated since last run, reading it from the start")
		return start, nil
	}
	fs.saved = pos
	fs.opts.logger.Info("file source: resuming from saved position", "offset", pos.Offset)
	return pos, nil
}

func (fs *TailingFileSource) savePosition() {
	if fs.positions == nil || fs.file == nil {
		return
	}
	pos := filePosition{fileID: fs.id, Offset: fs.offset, Discarding: fs.discarding}
	if pos == fs.saved {
		return
	}
	if err := fs.positions.Save(fs.posID, pos); err != nil {
		fs.opts.logger.Error("file source: failed to save position", "error", err)
		return
	}
	fs.saved = pos
}

const pollInterval = time.Second

func (fs *TailingFileSource) eventLoop() error {
	poll := time.NewTicker(pollInterval)
	defer poll.Stop()
	for {
		select {
		case <-fs.opts.ctx.Done():
			return nil
		case <-poll.C:
			if err := fs.readNewLines(); err != nil {
				return fmt.Errorf("file reading error: %w", err)
			}
			fs.savePosition()
		case event, ok := <-fs.watcher.Events:
			if !ok {
				fs.opts.logger.Debug("file source: file watcher events channel closed")
				return nil
			}
			if err := fs.handleFsEvent(event); err != nil {
				return fmt.Errorf("handling error: %w", err)
			}
		case err, ok := <-fs.watcher.Errors:
			if !ok {
				fs.opts.logger.Debug("file source: file watcher errors channel closed")
				return nil
			}
			return fmt.Errorf("file watcher: %w", err)
		}
	}
}

func (fs *TailingFileSource) handleFsEvent(event fsnotify.Event) error {
	switch {
	case event.Has(fsnotify.Write):
		if err := fs.readNewLines(); err != nil {
			return fmt.Errorf("file reading error: %w", err)
		}
	case event.Has(fsnotify.Rename) || event.Has(fsnotify.Remove):
		fs.opts.logger.Debug("file source: filesystem event occurred", "event", event.Op.String())
		if err := fs.swapToNewFile(); err != nil {
			return fmt.Errorf("swap to new file failed: %w", err)
		}
		if err := fs.readNewLines(); err != nil {
			return fmt.Errorf("failed to read new file: %w", err)
		}
	case event.Has(fsnotify.Chmod):
		fs.opts.logger.Debug("file source: filesystem event occurred", "event", event.Op.String())
		_, err := os.Stat(fs.fileName)
		if !os.IsNotExist(err) {
			fs.opts.logger.Debug("file source: file still exists after filesystem event")
			return nil
		}
		if err := fs.swapToNewFile(); err != nil {
			return fmt.Errorf("swap to new file failed: %w", err)
		}
		if err := fs.readNewLines(); err != nil {
			return fmt.Errorf("failed to read new file: %w", err)
		}
	}
	return nil
}

func (fs *TailingFileSource) readNewLines() error {
	// Get file size to see if it has shrunk since last read
	fInfo, err := fs.file.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat file: %w", err)
	}
	if fInfo.Size() < fs.offset {
		fs.offset = 0
		fs.discarding = false
		fs.opts.logger.Debug("file source: source file shrunk, resetting offset")
	}
	if _, err = fs.file.Seek(fs.offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek error (last offset): %w", err)
	}
	scanner := bufio.NewScanner(fs.file)
	scanner.Buffer(fs.buf, fs.maxLine+2)
	scanner.Split(fs.splitLines)
	for scanner.Scan() {
		select {
		case fs.out <- scanner.Text():
		case <-fs.opts.ctx.Done():
			fs.offset = fs.lineStart
			return nil
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scanner error: %w", err)
	}
	return nil
}

func (fs *TailingFileSource) splitLines(data []byte, _ bool) (int, []byte, error) {
	advance := 0
	for {
		i := bytes.IndexByte(data[advance:], '\n')
		if i < 0 {
			if len(data)-advance <= fs.maxLine+1 {
				return advance, nil, nil
			}
			if !fs.discarding {
				fs.opts.onDrop()
				fs.discarding = true
			}
			fs.offset += int64(len(data) - advance)
			return len(data), nil, nil
		}
		line := bytes.TrimSuffix(data[advance:advance+i], []byte{'\r'})
		advance += i + 1
		fs.offset += int64(i + 1)
		switch {
		case fs.discarding:
			fs.discarding = false
		case len(line) > fs.maxLine:
			fs.opts.onDrop()
		case len(line) > 0:
			fs.lineStart = fs.offset - int64(i+1)
			return advance, line, nil
		}
	}
}

func (fs *TailingFileSource) swapToNewFile() error {
	if err := fs.readNewLines(); err != nil {
		fs.opts.logger.Error("file source: failed to drain previous file during rotation", "error", err)
	}
	fs.cleanup()
	fs.offset = 0
	fs.discarding = false
	fs.opts.logger.Debug("file source: trying to access new source file")
	tick := time.NewTicker(time.Millisecond * 100)
	defer tick.Stop()
	cnt, logInterval := -1, 3000
	for loop := true; loop; cnt++ {
		select {
		case <-tick.C:
			err := fs.setupFileAndWatcher()
			if err == nil {
				fs.opts.logger.Info("file source: found new source file")
				loop = false
			} else if cnt == -1 || cnt == logInterval {
				fs.opts.logger.Error("file source: failing to access new source file", "error", err)
				cnt = 0
			}
		case <-fs.opts.ctx.Done():
			return fs.opts.ctx.Err()
		}
	}
	return nil
}

func (fs *TailingFileSource) cleanup() {
	if fs.file != nil {
		if err := fs.file.Close(); err != nil {
			fs.opts.logger.Error("file source: failed to close file", "error", err)
		}
		fs.file = nil
	}
	if fs.watcher != nil {
		if err := fs.watcher.Close(); err != nil {
			fs.opts.logger.Error("file source: failed to close file watcher", "error", err)
		}
		fs.watcher = nil
	}
}

// Via asynchronously streams data to the given Flow and returns it.
func (fs *TailingFileSource) Via(operator streams.Flow) streams.Flow {
	flow.DoStream(fs, operator)
	return operator
}

// Out returns the output channel of the TailingFileSource connector.
func (fs *TailingFileSource) Out() <-chan any {
	return fs.out
}
