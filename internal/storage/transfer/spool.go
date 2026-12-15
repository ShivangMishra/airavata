/**
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements. See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership. The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License. You may obtain a copy of the License at
*
* http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing,
* software distributed under the License is distributed on an
* "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
* KIND, either express or implied. See the License for the
* specific language governing permissions and limitations
* under the License.
 */

package transfer

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/apache/airavata/internal/storage"
)

const spoolPattern = "airavata-spool-"

// spooled is an object buffered in memory up to SpoolMemBytes, else in a temporary file Close removes.
type spooled struct {
	mem  []byte
	file *os.File
	size int64
	sums *hashes
}

// spool buffers r, hashing it on the way, and fails with ErrTooLarge past max bytes.
func (e *Engine) spool(r io.Reader, max int64) (*spooled, error) {
	sums := newHashes()
	var buf bytes.Buffer
	memMax := min(e.limits.SpoolMemBytes, max)
	n, err := io.Copy(io.MultiWriter(&buf, sums), io.LimitReader(r, memMax+1))
	if err != nil {
		return nil, err
	}
	if n <= memMax {
		return &spooled{mem: buf.Bytes(), size: n, sums: sums}, nil
	}

	if err := os.MkdirAll(e.limits.SpoolDir, 0o700); err != nil {
		return nil, fmt.Errorf("creating spool directory: %w", err)
	}
	f, err := os.CreateTemp(e.limits.SpoolDir, spoolPattern+"*")
	if err != nil {
		return nil, fmt.Errorf("creating spool file: %w", err)
	}
	s := &spooled{file: f, sums: sums}
	if _, err := f.Write(buf.Bytes()); err != nil {
		s.Close()
		return nil, fmt.Errorf("writing spool file: %w", err)
	}
	rest, err := io.Copy(io.MultiWriter(f, sums), io.LimitReader(r, max-n+1))
	if err != nil {
		s.Close()
		return nil, err
	}
	s.size = n + rest
	if s.size > max {
		s.Close()
		return nil, &TooLargeError{Limit: max, What: "spooled object"}
	}
	return s, nil
}

// Reader returns a fresh reader over the spooled bytes; it may be called again for a retry.
func (s *spooled) Reader() (io.Reader, error) {
	if s.file == nil {
		return bytes.NewReader(s.mem), nil
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return io.LimitReader(s.file, s.size), nil
}

func (s *spooled) Close() error {
	if s.file == nil {
		return nil
	}
	name := s.file.Name()
	s.file.Close()
	s.file = nil
	return os.Remove(name)
}

// sweepSpool removes spool files left by a worker that died mid-transfer.
func sweepSpool(dir string, olderThan time.Duration) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), spoolPattern) {
			continue
		}
		info, err := e.Info()
		if err != nil || time.Since(info.ModTime()) < olderThan {
			continue
		}
		os.Remove(filepath.Join(dir, e.Name()))
	}
}

// TooLargeError reports a transfer over a configured byte limit.
type TooLargeError struct {
	Limit int64
	What  string
}

func (e *TooLargeError) Error() string {
	return fmt.Sprintf("%s exceeds the %d byte limit", e.What, e.Limit)
}

// Unwrap classes the error as ErrInvalid, so a caller does not retry it.
func (e *TooLargeError) Unwrap() error { return storage.ErrInvalid }

// IsTooLarge reports whether err is a TooLargeError.
func IsTooLarge(err error) (*TooLargeError, bool) {
	var t *TooLargeError
	ok := errors.As(err, &t)
	return t, ok
}
