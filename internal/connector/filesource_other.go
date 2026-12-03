//go:build !windows

package connector

import (
	"errors"
	"os"
	"syscall"
)

func openTailFile(name string) (*os.File, error) {
	return os.Open(name) //nolint:gosec
}

func fileIdentity(f *os.File) (fileID, error) {
	info, err := f.Stat()
	if err != nil {
		return fileID{}, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileID{}, errors.New("file identity not available")
	}
	return fileID{Dev: uint64(st.Dev), Ino: st.Ino}, nil //nolint:gosec,unconvert // Dev is int32 on some platforms
}
