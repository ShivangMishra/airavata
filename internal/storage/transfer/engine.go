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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/apache/airavata/internal/storage"
)

// Verification is what a transfer actually proved about the bytes the destination holds.
type Verification string

const (
	// VerifiedChecksum: the store proved the whole object.
	VerifiedChecksum Verification = "CHECKSUM"
	// VerifiedPartChecksums: the store proved every part but not their assembly.
	VerifiedPartChecksums Verification = "PART_CHECKSUMS"
	// VerifiedSizeOnly: only the size was compared.
	VerifiedSizeOnly Verification = "SIZE_ONLY"
)

func (v Verification) rank() int {
	switch v {
	case VerifiedChecksum:
		return 3
	case VerifiedPartChecksums:
		return 2
	case VerifiedSizeOnly:
		return 1
	}
	return 0
}

// Weakest returns the weaker of two levels; an empty level is ignored.
func Weakest(a, b Verification) Verification {
	if a == "" {
		return b
	}
	if b == "" || a.rank() <= b.rank() {
		return a
	}
	return b
}

// RelayMode is how RELAY moved an object: streamed, or buffered first.
type RelayMode string

const (
	ModeStream RelayMode = "STREAM"
	ModeSpool  RelayMode = "SPOOL"
)

// Limits bound what the engine does on one worker.
type Limits struct {
	// MaxBytes caps what one relay may carry; 0 is unlimited.
	MaxBytes int64
	// MaxTransfers caps relay tasks running at once; a task over it waits.
	MaxTransfers int
	// MaxStreams is the global semaphore shared by object and part streams.
	MaxStreams int
	// MaxBytesPerSecond caps relay bandwidth; 0 is unlimited.
	MaxBytesPerSecond int64
	// Parallelism is how many objects or parts one task moves at once.
	Parallelism int
	SpoolDir    string
	// SpoolMaxBytes caps one spooled object; SpoolMemBytes is held in memory before a file is used.
	SpoolMaxBytes int64
	SpoolMemBytes int64
	// Readback re-reads and hashes when the destination can prove nothing better.
	Readback bool
	// RequireChecksum fails anything verified below CHECKSUM.
	RequireChecksum bool
	// ProgressInterval is how often a tree copy reports progress.
	ProgressInterval time.Duration
}

// DefaultLimits are what NewEngine uses for any limit left zero.
func DefaultLimits() Limits {
	return Limits{
		MaxTransfers:  8,
		MaxStreams:    32,
		Parallelism:   16,
		SpoolDir:      os.TempDir(),
		SpoolMaxBytes: 5 << 30,
		SpoolMemBytes: 8 * mib,

		ProgressInterval: 3 * time.Second,
	}
}

// Engine is the one copy implementation every transfer between stores goes through.
type Engine struct {
	limits    Limits
	transfers chan struct{}
	streams   chan struct{}
	limiter   *rate.Limiter
}

// NewEngine returns an engine and sweeps spool files a previous worker left behind.
func NewEngine(limits Limits) *Engine {
	d := DefaultLimits()
	if limits.MaxTransfers <= 0 {
		limits.MaxTransfers = d.MaxTransfers
	}
	if limits.MaxStreams <= 0 {
		limits.MaxStreams = d.MaxStreams
	}
	if limits.Parallelism <= 0 {
		limits.Parallelism = d.Parallelism
	}
	if limits.SpoolDir == "" {
		limits.SpoolDir = d.SpoolDir
	}
	if limits.SpoolMaxBytes <= 0 {
		limits.SpoolMaxBytes = d.SpoolMaxBytes
	}
	if limits.SpoolMemBytes <= 0 {
		limits.SpoolMemBytes = d.SpoolMemBytes
	}
	if limits.ProgressInterval <= 0 {
		limits.ProgressInterval = d.ProgressInterval
	}
	e := &Engine{
		limits:    limits,
		transfers: make(chan struct{}, limits.MaxTransfers),
		streams:   make(chan struct{}, limits.MaxStreams),
	}
	if limits.MaxBytesPerSecond > 0 {
		burst := int(min(max(limits.MaxBytesPerSecond, 64<<10), 1<<30))
		e.limiter = rate.NewLimiter(rate.Limit(limits.MaxBytesPerSecond), burst)
	}
	sweepSpool(limits.SpoolDir, time.Hour)
	return e
}

// Limits returns the engine's effective limits.
func (e *Engine) Limits() Limits { return e.limits }

// RunTask runs fn holding one of the worker's relay task slots, waiting for one if all are taken.
func (e *Engine) RunTask(ctx context.Context, fn func() error) error {
	if err := acquire(ctx, e.transfers); err != nil {
		return err
	}
	defer func() { <-e.transfers }()
	return fn()
}

func acquire(ctx context.Context, sem chan struct{}) error {
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Result is what one object's transfer proved.
type Result struct {
	Path         string
	Bytes        int64
	SHA256       string
	CRC32C       string
	Source       storage.ObjectInfo
	Destination  storage.ObjectInfo
	Verification Verification
	Mode         RelayMode
	// ServerCopy says the destination copied the object itself; no byte passed through the worker.
	ServerCopy bool
}

// Checksum is the canonical checksum to record, only when the destination proved it: sha256, else crc32c.
func (r Result) Checksum() string {
	if r.Verification != VerifiedChecksum {
		return ""
	}
	return r.Observed()
}

// Observed is the checksum of the bytes read from the source, whatever the destination proved.
func (r Result) Observed() string {
	if r.SHA256 != "" {
		return "sha256:" + r.SHA256
	}
	if r.CRC32C != "" {
		return "crc32c:" + r.CRC32C
	}
	return ""
}

// CopyObject relays one object from src to dst.
func (e *Engine) CopyObject(ctx context.Context, src storage.Store, srcPath string, dst storage.Store, dstPath string) (Result, error) {
	info, err := src.Stat(ctx, srcPath)
	if err != nil {
		return Result{}, err
	}
	return e.relayObject(ctx, src, info, dst, dstPath, nil, nil)
}

// CopyObjectResumable is CopyObject keeping a large object's upload in uploads, so a retry sends only the missing parts.
func (e *Engine) CopyObjectResumable(ctx context.Context, src storage.Store, srcPath string, dst storage.Store, dstPath string, uploads UploadJournal) (Result, error) {
	if uploads != nil && !uploads.KeepFailed() {
		defer AbortKept(ctx, dst, uploads)
	}
	info, err := src.Stat(ctx, srcPath)
	if err != nil {
		return Result{}, err
	}
	return e.relayObject(ctx, src, info, dst, dstPath, nil, uploads)
}

// relayObject copies one object server-side where it can, else streamed; refused remembers a destination that would not.
func (e *Engine) relayObject(ctx context.Context, src storage.Store, info storage.ObjectInfo, dst storage.Store, dstPath string,
	refused *atomic.Bool, uploads UploadJournal) (Result, error) {
	if refused == nil || !refused.Load() {
		res, copied, err := e.serverCopy(ctx, src, info, dst, dstPath)
		if copied || err != nil {
			return res, err
		}
		if refused != nil {
			refused.Store(true)
		}
	}
	srcPath := info.Path
	if e.limits.MaxBytes > 0 && info.Size > e.limits.MaxBytes {
		return Result{}, &TooLargeError{Limit: e.limits.MaxBytes, What: "object " + srcPath}
	}
	if mw, ok := dst.(storage.MultipartWriter); ok {
		if l := mw.PartLimits(); l.Threshold > 0 && info.Size >= l.Threshold {
			return e.copyParts(ctx, src, info, dst, mw, dstPath, uploads)
		}
	}
	if err := acquire(ctx, e.streams); err != nil {
		return Result{}, err
	}
	defer func() { <-e.streams }()
	ctx, release, err := reserveSessions(ctx, src, dst)
	if err != nil {
		return Result{}, err
	}
	defer release()

	r := &sourceRead{ctx: ctx, src: src, want: info}
	defer r.Close()
	res, err := e.write(ctx, r, info.Size, info.Mode, dst, dstPath)
	if err != nil {
		return Result{}, err
	}
	res.Path, res.Source = srcPath, info
	if r.r != nil {
		res.Source = r.got
	}
	return res, nil
}

// reserveSessions takes at once the connection sessions a copy between src and dst holds together.
func reserveSessions(ctx context.Context, src, dst storage.Store) (context.Context, func(), error) {
	if r, ok := dst.(storage.SessionReserver); ok {
		return r.ReserveSessions(ctx, src)
	}
	if r, ok := src.(storage.SessionReserver); ok {
		return r.ReserveSessions(ctx, dst)
	}
	return ctx, func() {}, nil
}

// serverCopy has dst copy the object itself; copied is false when it cannot or cannot prove it, and the caller relays.
func (e *Engine) serverCopy(ctx context.Context, src storage.Store, info storage.ObjectInfo, dst storage.Store, dstPath string) (res Result, copied bool, err error) {
	c, ok := dst.(storage.ServerSideCopier)
	if !ok {
		return Result{}, false, nil
	}
	out, err := c.CopyFrom(ctx, src, info, dstPath, e.limits.Parallelism)
	if class := storage.Classify(err); class == storage.ErrUnsupported || class == storage.ErrPermission {
		return Result{}, false, nil
	}
	if err != nil {
		return Result{}, true, err
	}
	res = Result{Path: info.Path, Bytes: info.Size, CRC32C: out.Checksums[storage.CRC32C], Source: info, Destination: out,
		Verification: VerifiedSizeOnly, ServerCopy: true}
	// A copy the store made but cannot prove is dropped for a relay, which reads and checks every byte.
	unproven := func(why string) (Result, bool, error) {
		slog.Warn("server-side copy did not verify; relaying instead", "path", dstPath, "reason", why)
		_ = dst.Delete(context.WithoutCancel(ctx), dstPath)
		return Result{}, false, nil
	}
	if out.Size != info.Size {
		return unproven("size differs")
	}
	want, got := info.Checksums[storage.CRC32C], out.Checksums[storage.CRC32C]
	if want == "" && got != "" {
		// A listing carries no checksum: the source's own, at the revision copied, is what the copy must match.
		if st, err := src.Stat(ctx, info.Path); err == nil && st.Revision == info.Revision {
			want = st.Checksums[storage.CRC32C]
		}
	}
	if want != "" && got != "" {
		if want != got {
			return unproven("checksum differs")
		}
		res.Verification = VerifiedChecksum
	}
	if e.limits.RequireChecksum && res.Verification != VerifiedChecksum {
		return unproven("no checksum to compare and a checksum is required")
	}
	return res, true, nil
}

// Upload relays a body that cannot be re-read; one of unknown size is spooled only where the store needs the size.
func (e *Engine) Upload(ctx context.Context, body io.Reader, size int64, dst storage.Store, dstPath string) (Result, error) {
	limit := e.limits.MaxBytes
	if size >= 0 {
		if limit > 0 && size > limit {
			return Result{}, &TooLargeError{Limit: limit, What: "upload"}
		}
		return e.write(ctx, body, size, 0, dst, dstPath)
	}
	if limit > 0 {
		body = &capReader{r: body, remaining: limit, limit: limit}
	}
	counted := &countingReader{r: body}
	res, err := e.write(ctx, counted, -1, 0, dst, dstPath)
	// Spool only if the store refused before reading: the rest alone would be a truncated object.
	if !errors.Is(err, storage.ErrUnsupported) || counted.n > 0 {
		return res, err
	}
	spoolMax := e.limits.SpoolMaxBytes
	if limit > 0 {
		spoolMax = min(spoolMax, limit)
	}
	sp, err := e.spool(body, spoolMax)
	if err != nil {
		return Result{}, err
	}
	defer sp.Close()
	r, err := sp.Reader()
	if err != nil {
		return Result{}, err
	}
	res, err = e.write(ctx, r, sp.size, 0, dst, dstPath)
	if err != nil {
		return Result{}, err
	}
	res.Mode = ModeSpool
	return res, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	c.n += int64(n)
	return n, err
}

type capReader struct {
	r         io.Reader
	remaining int64
	limit     int64
}

func (c *capReader) Read(b []byte) (int, error) {
	if c.remaining < 0 {
		return 0, &TooLargeError{Limit: c.limit, What: "upload"}
	}
	if int64(len(b)) > c.remaining+1 {
		b = b[:c.remaining+1]
	}
	n, err := c.r.Read(b)
	c.remaining -= int64(n)
	if c.remaining < 0 {
		return n, &TooLargeError{Limit: c.limit, What: "upload"}
	}
	return n, err
}

// write streams r into dst, hashing as it goes, then verifies what the destination holds.
func (e *Engine) write(ctx context.Context, r io.Reader, size int64, mode fs.FileMode, dst storage.Store, dstPath string) (Result, error) {
	w, err := dst.NewWriter(ctx, dstPath, storage.WriteOptions{Size: size, Mode: mode})
	if err != nil {
		return Result{}, err
	}
	defer w.Abort()
	// A writer that hashes as it writes saves hashing every byte twice.
	d, digests := w.(storage.Digester)
	src, sums := e.throttle(ctx, r), newHashes()
	if !digests {
		src = io.TeeReader(src, sums)
	}
	n, err := io.Copy(w, src)
	if err != nil {
		return Result{}, err
	}
	if size >= 0 && n != size {
		return Result{}, fmt.Errorf("read %d bytes, expected %d", n, size)
	}
	sha, crc := sums.sha256(), sums.crc32c()
	if digests {
		got := d.Digests()
		sha, crc = got[storage.SHA256], got[storage.CRC32C]
	}
	info, err := w.Commit()
	if err != nil {
		return Result{}, err
	}
	res := Result{Path: dstPath, Bytes: n, SHA256: sha, CRC32C: crc, Destination: info, Mode: ModeStream}
	if res.Verification, err = e.verify(ctx, dst, dstPath, info, res); err != nil {
		return Result{}, err
	}
	return res, nil
}

// verify proves by the strongest means it has that dst holds the bytes streamed, and deletes the object otherwise.
func (e *Engine) verify(ctx context.Context, dst storage.Store, p string, info storage.ObjectInfo, res Result) (Verification, error) {
	level := VerifiedSizeOnly
	mismatch := info.Size != res.Bytes
	switch {
	case info.Checksums[storage.SHA256] != "":
		mismatch = mismatch || info.Checksums[storage.SHA256] != res.SHA256
		level = VerifiedChecksum
	case info.Checksums[storage.CRC32C] != "":
		mismatch = mismatch || info.Checksums[storage.CRC32C] != res.CRC32C
		level = VerifiedChecksum
	default:
		if h, ok := dst.(storage.Hasher); ok {
			sum, err := h.Hash(ctx, p, storage.SHA256)
			if err == nil {
				mismatch = mismatch || sum != res.SHA256
				level = VerifiedChecksum
				break
			}
			if !errors.Is(err, storage.ErrUnsupported) {
				_ = dst.Delete(context.WithoutCancel(ctx), p)
				return "", err
			}
		}
		if e.limits.Readback {
			sum, err := readBack(ctx, dst, p)
			if err != nil {
				_ = dst.Delete(context.WithoutCancel(ctx), p)
				return "", err
			}
			mismatch = mismatch || sum != res.SHA256
			level = VerifiedChecksum
		}
	}
	if mismatch {
		_ = dst.Delete(context.WithoutCancel(ctx), p)
		return "", storage.Wrap(storage.ErrTransient, "verify", p, errors.New("destination does not hold the bytes that were sent"))
	}
	if e.limits.RequireChecksum && level != VerifiedChecksum {
		_ = dst.Delete(context.WithoutCancel(ctx), p)
		return "", checksumRequired(p, level)
	}
	return level, nil
}

// checksumRequired is the permanent failure of a transfer the destination proved only by level.
func checksumRequired(p string, level Verification) error {
	return storage.Wrap(storage.ErrUnsupported, "verify", p, storage.Reason("verified only "+string(level)+" and a checksum is required"))
}

func readBack(ctx context.Context, st storage.Store, p string) (string, error) {
	r, _, err := st.NewReader(ctx, p, storage.ReadOptions{})
	if err != nil {
		return "", err
	}
	defer r.Close()
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// copyParts relays a large object in parts; a resumed upload found gone starts again once.
func (e *Engine) copyParts(ctx context.Context, src storage.Store, info storage.ObjectInfo, dst storage.Store, mw storage.MultipartWriter,
	dstPath string, uploads UploadJournal) (Result, error) {
	res, resumed, err := e.copyPartsOnce(ctx, src, info, dst, mw, dstPath, uploads)
	if resumed && storage.Classify(err) == storage.ErrNotFound {
		slog.Warn("kept upload is gone; starting it again", "path", dstPath)
		res, _, err = e.copyPartsOnce(ctx, src, info, dst, mw, dstPath, uploads)
	}
	return res, err
}

func (e *Engine) copyPartsOnce(ctx context.Context, src storage.Store, info storage.ObjectInfo, dst storage.Store, mw storage.MultipartWriter,
	dstPath string, uploads UploadJournal) (res Result, resumed bool, err error) {
	partSize, parts, err := PartSize(info.Size, mw.PartLimits())
	if err != nil {
		return Result{}, false, err
	}
	up, err := e.openUpload(ctx, info, mw, dstPath, partSize, parts, uploads)
	if err != nil {
		return Result{}, false, err
	}
	resumed = up.resumed
	pw, crcs, done := up.pw, up.crcs, up.done
	defer func() {
		keep := err != nil && up.journal != nil && up.journal.KeepFailed() && retryable(err)
		if keep {
			up.rpw.Detach()
			return
		}
		pw.Abort()
		if up.journal != nil {
			_ = up.journal.EndUpload(context.WithoutCancel(ctx), dstPath)
		}
	}()

	pctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	work := make(chan int)
	var wg sync.WaitGroup
	for range min(e.limits.Parallelism, parts) {
		wg.Go(func() {
			for i := range work {
				if err := e.copyPart(pctx, src, info, pw, i, partSize, crcs); err != nil {
					cancel(err)
					continue
				}
				if up.journal != nil {
					rec := PartRecord{Number: i + 1, Size: min(partSize, info.Size-int64(i)*partSize), CRC32C: encodeCRC32C(crcs[i])}
					if err := up.journal.RecordPart(context.WithoutCancel(pctx), dstPath, rec); err != nil {
						cancel(err)
					}
				}
			}
		})
	}
	for i := range parts {
		if done[i] {
			continue
		}
		select {
		case work <- i:
		case <-pctx.Done():
		}
		if pctx.Err() != nil {
			break
		}
	}
	close(work)
	wg.Wait()
	if err := context.Cause(pctx); err != nil {
		return Result{}, resumed, err
	}

	whole := crcs[0]
	for i := 1; i < parts; i++ {
		whole = crc32cCombine(whole, crcs[i], min(partSize, info.Size-int64(i)*partSize))
	}
	crc := encodeCRC32C(whole)
	out, err := pw.Commit(storage.Checksums{storage.CRC32C: crc})
	if err != nil {
		return Result{}, resumed, err
	}
	if up.journal != nil {
		_ = up.journal.EndUpload(context.WithoutCancel(ctx), dstPath)
		up.journal = nil
	}
	res = Result{Path: info.Path, Bytes: info.Size, CRC32C: crc, Source: info, Destination: out, Mode: ModeStream,
		Verification: VerifiedSizeOnly}
	if out.Size != info.Size {
		_ = dst.Delete(context.WithoutCancel(ctx), dstPath)
		return Result{}, resumed, storage.Wrap(storage.ErrTransient, "verify", dstPath, errors.New("assembled object differs in size"))
	}
	if v, ok := pw.(storage.PartVerifier); ok && v.PartsVerified() {
		res.Verification = VerifiedPartChecksums
	}
	if got := out.Checksums[storage.CRC32C]; got != "" {
		if got != crc || out.Size != info.Size {
			_ = dst.Delete(context.WithoutCancel(ctx), dstPath)
			return Result{}, resumed, storage.Wrap(storage.ErrTransient, "verify", dstPath, errors.New("assembled object does not match its parts"))
		}
		res.Verification = VerifiedChecksum
	}
	if e.limits.RequireChecksum && res.Verification != VerifiedChecksum {
		_ = dst.Delete(context.WithoutCancel(ctx), dstPath)
		return Result{}, resumed, checksumRequired(dstPath, res.Verification)
	}
	return res, resumed, nil
}

// maxUploadAge is how long a kept upload may be resumed, under the common 7-day rule that aborts stale uploads.
const maxUploadAge = 5 * 24 * time.Hour

// openedUpload is a part upload to fill: the parts done holds, with their CRC-32Cs, and the journal keeping it.
type openedUpload struct {
	pw      storage.PartWriter
	rpw     storage.ResumablePartWriter
	journal UploadJournal
	resumed bool
	crcs    []uint32
	done    []bool
}

// openUpload resumes the kept upload when it still fits the source, else aborts it and starts afresh.
func (e *Engine) openUpload(ctx context.Context, info storage.ObjectInfo, mw storage.MultipartWriter, dstPath string,
	partSize int64, parts int, uploads UploadJournal) (openedUpload, error) {
	up := openedUpload{crcs: make([]uint32, parts), done: make([]bool, parts)}
	rmw, resumable := mw.(storage.ResumableMultipartWriter)
	if uploads != nil && resumable && info.Revision != "" {
		kept, ok, err := uploads.Upload(ctx, dstPath)
		if err != nil {
			return up, err
		}
		if ok {
			fits := kept.SourceRevision == info.Revision && kept.SourceSize == info.Size && kept.PartSize == partSize &&
				time.Since(kept.Started) < maxUploadAge
			var rpw storage.ResumablePartWriter
			var held []storage.UploadedPart
			if fits {
				rpw, held, err = rmw.ResumeMultipartWriter(ctx, dstPath, kept.UploadID)
			}
			switch {
			case fits && err == nil:
				for _, h := range held {
					i := h.Number - 1
					rec, ok := kept.Parts[h.Number]
					crc, cerr := decodeCRC32C(rec.CRC32C)
					if i < 0 || i >= parts || !ok || cerr != nil || rec.Size != h.Size || h.Size != min(partSize, info.Size-int64(i)*partSize) ||
						(h.CRC32C != "" && h.CRC32C != rec.CRC32C) {
						continue
					}
					up.done[i], up.crcs[i] = true, crc
				}
				up.pw, up.rpw, up.journal, up.resumed = rpw, rpw, uploads, true
				return up, nil
			case fits && retryable(err):
				return up, err
			default:
				// Stale, gone, or its parts may not be listed: start afresh.
				if aerr := rmw.AbortMultipartUpload(ctx, dstPath, kept.UploadID); aerr != nil {
					slog.Warn("could not abort a kept upload", "path", dstPath, "error", aerr)
				}
			}
			if err := uploads.EndUpload(ctx, dstPath); err != nil {
				return up, err
			}
		}
	}
	pw, err := mw.NewMultipartWriter(ctx, dstPath, storage.WriteOptions{Size: info.Size, Mode: info.Mode})
	if err != nil {
		return up, err
	}
	up.pw = pw
	if rpw, ok := pw.(storage.ResumablePartWriter); ok && uploads != nil && info.Revision != "" {
		err := uploads.StartUpload(ctx, Upload{Path: dstPath, UploadID: rpw.UploadID(), SourceSize: info.Size,
			SourceRevision: info.Revision, PartSize: partSize, Started: time.Now()})
		if err != nil {
			pw.Abort()
			return up, err
		}
		up.rpw, up.journal = rpw, uploads
	}
	return up, nil
}

// AbortKept aborts every upload still kept, as the last attempt, or one ending the task, must.
func AbortKept(ctx context.Context, dst storage.Store, uploads UploadJournal) {
	ctx = context.WithoutCancel(ctx)
	kept, err := uploads.Kept(ctx)
	if err != nil {
		slog.Warn("could not list kept uploads", "error", err)
		return
	}
	rmw, ok := dst.(storage.ResumableMultipartWriter)
	for _, u := range kept {
		if ok {
			if err := rmw.AbortMultipartUpload(ctx, u.Path, u.UploadID); err != nil {
				slog.Warn("could not abort a kept upload", "path", u.Path, "error", err)
				continue
			}
		}
		if err := uploads.EndUpload(ctx, u.Path); err != nil {
			slog.Warn("could not forget a kept upload", "path", u.Path, "error", err)
		}
	}
}

// retryable is an error a later attempt may get past: transient, unclassified, or the attempt cancelled.
func retryable(err error) bool {
	switch storage.Classify(err) {
	case nil, storage.ErrTransient:
		return true
	}
	return false
}

// Upload is a large object's part upload kept across attempts.
type Upload struct {
	Path           string
	UploadID       string
	SourceSize     int64
	SourceRevision string
	PartSize       int64
	Started        time.Time
	// Parts are the parts recorded as sent, by number.
	Parts map[int]PartRecord
}

// PartRecord is a part sent, with the CRC-32C of the source bytes it carries.
type PartRecord struct {
	Number int
	Size   int64
	CRC32C string
}

// UploadJournal keeps uploads across a task's attempts; a Journal that implements it makes tree copies resumable too.
type UploadJournal interface {
	Upload(ctx context.Context, path string) (Upload, bool, error)
	StartUpload(ctx context.Context, u Upload) error
	RecordPart(ctx context.Context, path string, p PartRecord) error
	EndUpload(ctx context.Context, path string) error
	// Kept lists the uploads still kept, so the last attempt can abort every one.
	Kept(ctx context.Context) ([]Upload, error)
	// KeepFailed says a failed upload is kept for another attempt; false on the last one, which aborts it.
	KeepFailed() bool
}

func (e *Engine) copyPart(ctx context.Context, src storage.Store, info storage.ObjectInfo, pw storage.PartWriter, i int, partSize int64, crcs []uint32) error {
	if err := acquire(ctx, e.streams); err != nil {
		return err
	}
	defer func() { <-e.streams }()
	ctx, release, err := reserveSessions(ctx, src, nil)
	if err != nil {
		return err
	}
	defer release()
	offset := int64(i) * partSize
	length := min(partSize, info.Size-offset)
	h := crc32.New(castagnoli)
	part := &sourceRead{ctx: ctx, src: src, want: info, opts: storage.ReadOptions{Offset: offset, Length: length}}
	defer part.Close()
	if err := pw.WritePart(ctx, i+1, io.TeeReader(e.throttle(ctx, part), h), length); err != nil {
		return part.blame(err, length)
	}
	crcs[i] = h.Sum32()
	return nil
}

// sourceRead opens the source on first Read, once the writer holds its memory, and tells a broken source from a failing writer.
type sourceRead struct {
	ctx  context.Context
	src  storage.Store
	want storage.ObjectInfo
	opts storage.ReadOptions
	got  storage.ObjectInfo
	r    io.ReadCloser
	n    int64
	eof  bool
	err  error
}

func (s *sourceRead) Read(b []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	if s.r == nil {
		r, got, err := s.src.NewReader(s.ctx, s.want.Path, s.opts)
		if err != nil {
			s.err = err
			return 0, err
		}
		s.r, s.got = r, got
		if got.Size != s.want.Size || (got.Revision != "" && s.want.Revision != "" && got.Revision != s.want.Revision) {
			s.err = storage.Wrap(storage.ErrTransient, "read", s.want.Path, errors.New("source changed during the copy"))
			return 0, s.err
		}
	}
	n, err := s.r.Read(b)
	s.n += int64(n)
	switch {
	case err == io.EOF:
		s.eof = true
	case err != nil:
		s.err = err
	}
	return n, err
}

func (s *sourceRead) Close() error {
	if s.r == nil {
		return nil
	}
	return s.r.Close()
}

// blame returns a source that failed or ended early as a transient error, else the writer's err.
func (s *sourceRead) blame(err error, want int64) error {
	switch {
	case s.err != nil:
		return storage.Wrap(storage.ErrTransient, "read", s.want.Path, s.err)
	case s.eof && s.n < want:
		return storage.Wrap(storage.ErrTransient, "read", s.want.Path, fmt.Errorf("source ended after %d of %d bytes", s.n, want))
	}
	return err
}

// throttle applies the worker's bandwidth limit to r.
func (e *Engine) throttle(ctx context.Context, r io.Reader) io.Reader {
	if e.limiter == nil {
		return r
	}
	return &throttled{ctx: ctx, r: r, l: e.limiter}
}

type throttled struct {
	ctx context.Context
	r   io.Reader
	l   *rate.Limiter
}

func (t *throttled) Read(b []byte) (int, error) {
	if len(b) > t.l.Burst() {
		b = b[:t.l.Burst()]
	}
	n, err := t.r.Read(b)
	if n > 0 {
		if werr := t.l.WaitN(t.ctx, n); werr != nil {
			return n, werr
		}
	}
	return n, err
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// hashes computes SHA-256 and CRC-32C in one pass.
type hashes struct {
	sha hash.Hash
	crc hash.Hash32
}

func newHashes() *hashes { return &hashes{sha: sha256.New(), crc: crc32.New(castagnoli)} }

func (h *hashes) Write(b []byte) (int, error) {
	h.sha.Write(b)
	h.crc.Write(b)
	return len(b), nil
}

func (h *hashes) sha256() string { return hex.EncodeToString(h.sha.Sum(nil)) }
func (h *hashes) crc32c() string { return encodeCRC32C(h.crc.Sum32()) }

// Entry is one object a tree copy has verified, as the journal records it.
type Entry struct {
	Path     string
	Size     int64
	SHA256   string
	CRC32C   string
	Revision string
	// SourceSize and SourceRevision describe the source copied; a retry skips only while the source still matches.
	SourceSize     int64
	SourceRevision string
	// Verification is what the object's transfer proved; empty when the journal predates it.
	Verification Verification
}

// Journal records verified objects, so a retried tree copy skips them using a listing alone.
type Journal interface {
	Completed(ctx context.Context) (map[string]Entry, error)
	Record(ctx context.Context, e Entry) error
}

// Progress is a running total, reported at most every Limits.ProgressInterval.
type Progress struct {
	BytesDone, BytesTotal     int64
	ObjectsDone, ObjectsTotal int64
}

// TreeResult summarises a tree copy.
type TreeResult struct {
	Objects      int64
	Bytes        int64
	Skipped      int64
	Verification Verification
	// ManifestDigest is SHA-256 over the sorted "path size checksum" lines.
	ManifestDigest string
	Mode           RelayMode
}

// CopyTree copies srcPrefix to dstPrefix, skipping objects journaled done that both listings show unchanged.
func (e *Engine) CopyTree(ctx context.Context, src storage.Store, srcPrefix string, dst storage.Store, dstPrefix string,
	journal Journal, progress func(Progress)) (TreeResult, error) {
	srcPrefix, dstPrefix = dirPrefix(srcPrefix), dirPrefix(dstPrefix)
	if kept, ok := journal.(UploadJournal); ok && !kept.KeepFailed() {
		defer AbortKept(ctx, dst, kept)
	}
	done, err := journal.Completed(ctx)
	if err != nil {
		return TreeResult{}, err
	}
	existing := map[string]storage.ObjectInfo{}
	for info, err := range dst.List(ctx, dstPrefix, storage.ListOptions{}) {
		if errors.Is(err, storage.ErrUnsupported) {
			break
		}
		if err != nil {
			return TreeResult{}, err
		}
		existing[strings.TrimPrefix(info.Path, dstPrefix)] = info
	}

	var objects []storage.ObjectInfo
	var total int64
	for info, err := range src.List(ctx, srcPrefix, storage.ListOptions{}) {
		if err != nil {
			return TreeResult{}, err
		}
		objects = append(objects, info)
		total += info.Size
	}
	if e.limits.MaxBytes > 0 && total > e.limits.MaxBytes {
		return TreeResult{}, &TooLargeError{Limit: e.limits.MaxBytes, What: "directory " + srcPrefix}
	}

	var (
		mu       sync.Mutex
		entries  = make([]Entry, 0, len(objects))
		level    Verification
		prog     = Progress{BytesTotal: total, ObjectsTotal: int64(len(objects))}
		skipped  int64
		sending  sync.Mutex
		lastSent time.Time
	)
	// report runs outside mu, so a slow callback holds up no worker; one already sending skips the rest.
	report := func(force bool) {
		if progress == nil {
			return
		}
		if force {
			sending.Lock()
		} else if !sending.TryLock() {
			return
		}
		defer sending.Unlock()
		mu.Lock()
		due := force || time.Since(lastSent) >= e.limits.ProgressInterval
		snapshot := prog
		mu.Unlock()
		if due {
			lastSent = time.Now()
			progress(snapshot)
		}
	}

	var noServerCopy atomic.Bool
	uploads, _ := journal.(UploadJournal)
	pctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	work := make(chan storage.ObjectInfo)
	var wg sync.WaitGroup
	for range min(e.limits.Parallelism, max(len(objects), 1)) {
		wg.Go(func() {
			for info := range work {
				rel := strings.TrimPrefix(info.Path, srcPrefix)
				if d, ok := done[rel]; ok && unchanged(d, info, existing[rel]) {
					mu.Lock()
					entries = append(entries, d)
					level = Weakest(level, cmp.Or(d.Verification, VerifiedSizeOnly))
					skipped++
					prog.BytesDone += d.Size
					prog.ObjectsDone++
					mu.Unlock()
					continue
				}
				res, err := e.relayObject(pctx, src, info, dst, dstPrefix+rel, &noServerCopy, uploads)
				if err != nil {
					cancel(err)
					continue
				}
				entry := Entry{Path: rel, Size: res.Bytes, SHA256: res.SHA256, CRC32C: res.CRC32C, Revision: res.Destination.Revision,
					SourceSize: res.Source.Size, SourceRevision: res.Source.Revision, Verification: res.Verification}
				if err := journal.Record(pctx, entry); err != nil {
					cancel(err)
					continue
				}
				mu.Lock()
				entries = append(entries, entry)
				level = Weakest(level, res.Verification)
				prog.BytesDone += res.Bytes
				prog.ObjectsDone++
				mu.Unlock()
				report(false)
			}
		})
	}
	for _, info := range objects {
		select {
		case work <- info:
		case <-pctx.Done():
		}
		if pctx.Err() != nil {
			break
		}
	}
	close(work)
	wg.Wait()
	if err := context.Cause(pctx); err != nil {
		return TreeResult{}, err
	}
	report(true)
	if level == "" {
		level = VerifiedChecksum
	}
	return TreeResult{
		Objects:        int64(len(entries)),
		Bytes:          prog.BytesDone,
		Skipped:        skipped,
		Verification:   level,
		ManifestDigest: ManifestDigest(entries),
		Mode:           ModeStream,
	}, nil
}

// dirPrefix ends a non-empty prefix in "/", so "dir" never matches "dir2/".
func dirPrefix(p string) string {
	if p == "" || strings.HasSuffix(p, "/") {
		return p
	}
	return p + "/"
}

// unchanged reports whether a journaled object is still the same on both sides; an entry without a source revision never is.
func unchanged(d Entry, src, dst storage.ObjectInfo) bool {
	return d.SourceRevision != "" && src.Size == d.SourceSize && src.Revision == d.SourceRevision &&
		dst.Path != "" && dst.Size == d.Size && dst.Revision == d.Revision
}

// ManifestDigest is SHA-256 over the sorted "path size checksum" lines of a tree.
func ManifestDigest(entries []Entry) string {
	lines := make([]string, 0, len(entries))
	for _, e := range entries {
		sum := e.SHA256
		if sum == "" {
			sum = "crc32c:" + e.CRC32C
		}
		lines = append(lines, fmt.Sprintf("%s %d %s\n", e.Path, e.Size, sum))
	}
	slices.Sort(lines)
	h := sha256.New()
	for _, l := range lines {
		io.WriteString(h, l)
	}
	return hex.EncodeToString(h.Sum(nil))
}
