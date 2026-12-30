package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"unicode/utf8"
)

// Callers serialize all operations on a log under the owning store's mutex.
type appendLog struct {
	*os.File
	path   string
	broken error
}

// Each successful append ends with a newline. Reject incomplete tails instead
// of treating a prefix as the full history and later compacting away work.
func loadLog[T any](path string, validate func(T) error) (*appendLog, []T, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, nil, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	rows := make([]T, 0)
	reader := bufio.NewReader(f)
	for line := 1; ; line++ {
		raw, err := reader.ReadBytes('\n')
		if errors.Is(err, io.EOF) && len(raw) == 0 {
			break
		}
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		if err != nil {
			return nil, nil, fmt.Errorf("%s:%d: %w", path, line, err)
		}
		if !utf8.Valid(raw) {
			return nil, nil, fmt.Errorf("%s:%d: invalid UTF-8", path, line)
		}
		var row T
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, nil, fmt.Errorf("%s:%d: %w", path, line, err)
		}
		if err := validate(row); err != nil {
			return nil, nil, fmt.Errorf("%s:%d: %w", path, line, err)
		}
		rows = append(rows, row)
	}
	ok = true
	return &appendLog{File: f, path: path}, rows, nil
}

func (l *appendLog) appendRow(row any) error {
	if l.broken != nil {
		return l.broken
	}
	size, err := l.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if err = json.NewEncoder(l.File).Encode(row); err == nil {
		err = l.Sync()
	}
	if err == nil {
		return nil
	}
	// Recover from a partial write before allowing a retry on this handle.
	if rollback := l.Truncate(size); rollback != nil {
		l.broken = errors.Join(err, rollback)
	} else if rollback := l.Sync(); rollback != nil {
		l.broken = errors.Join(err, rollback)
	}
	if l.broken != nil {
		return l.broken
	}
	return err
}

// Rename is the commit point. The new descriptor stays open for appends.
// Never report a failed transaction after the new path has become visible.
func replaceFile(path string, write func(io.Writer) error) (*os.File, error) {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_APPEND|os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			f.Close()
			os.Remove(tmp)
		}
	}()
	buffer := bufio.NewWriter(f)
	if err := write(buffer); err != nil {
		return nil, err
	}
	if err := buffer.Flush(); err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return nil, err
	}
	committed = true
	dir, err := os.Open(filepath.Dir(path))
	if err == nil {
		err = dir.Sync()
		dir.Close()
	}
	if err != nil {
		log.Printf("directory sync after committing %s: %v", path, err)
	}
	return f, nil
}

func rewriteLog[T any](l *appendLog, rows []T) error {
	if l.broken != nil {
		return l.broken
	}
	f, err := replaceFile(l.path, func(w io.Writer) error {
		enc := json.NewEncoder(w)
		for i := range rows {
			if err := enc.Encode(&rows[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	old := l.File
	l.File = f
	if err := old.Close(); err != nil {
		log.Printf("close old log: %v", err)
	}
	return nil
}

func saveOffsets(path string, offsets map[string]int) error {
	f, err := replaceFile(path, func(w io.Writer) error { return json.NewEncoder(w).Encode(offsets) })
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		log.Printf("close committed offsets: %v", err)
	}
	return nil
}

func readOffsets(path string, count int) (map[string]int, error) {
	offsets := make(map[string]int)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return offsets, nil
	}
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(data) {
		return nil, errors.New("invalid UTF-8 in offsets")
	}
	if err := json.Unmarshal(data, &offsets); err != nil {
		return nil, err
	}
	if offsets == nil {
		return nil, errors.New("null offset map")
	}
	for group, offset := range offsets {
		if offset < 0 || offset > count {
			return nil, fmt.Errorf("invalid offset %d for group %q", offset, group)
		}
	}
	return offsets, nil
}
