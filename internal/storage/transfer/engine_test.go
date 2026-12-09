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
	"context"
	"crypto/rand"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/memstore"
)

func open(t *testing.T, d *memstore.Driver, bucket string) storage.Store {
	t.Helper()
	st, err := d.Open(context.Background(), storage.Target{Config: memstore.Config{Bucket: bucket}})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return st
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

func TestPlan(t *testing.T) {
	d := memstore.New()
	a, b := open(t, d, "a"), open(t, d, "b")
	sshLike := struct{ storage.Store }{a} // hides ServerSideCopier
	tests := []struct {
		name     string
		src, dst Endpoint
		policy   string
		want     Strategy
		wantErr  bool
	}{
		{"same location is in place", Endpoint{Kind: "SCP", Store: a, Location: "cfg:/w/out"}, Endpoint{Kind: "SCP", Store: a, Location: "cfg:/w/out"}, "", InPlace, false},
		{"same provider copies server side", Endpoint{Kind: "MEM", Store: a}, Endpoint{Kind: "MEM", Store: b}, "", ServerCopy, false},
		{"different kinds relay", Endpoint{Kind: "SCP", Store: a}, Endpoint{Kind: "MEM", Store: b}, "", Relay, false},
		{"no copier relays", Endpoint{Kind: "SCP", Store: a}, Endpoint{Kind: "SCP", Store: sshLike}, "", Relay, false},
		{"policy forbids server copy", Endpoint{Kind: "MEM", Store: a}, Endpoint{Kind: "MEM", Store: b}, "RELAY,IN_PLACE", Relay, false},
		{"policy forbids relay", Endpoint{Kind: "SCP", Store: a}, Endpoint{Kind: "MEM", Store: b}, "SERVER_COPY", "", true},
		{"unreachable side", Endpoint{Kind: "SCP", Store: a}, Endpoint{Kind: "K8S"}, "", "", true},
		{"direct is never chosen", Endpoint{Kind: "SCP", Store: a}, Endpoint{Kind: "MEM", Store: b}, "DIRECT", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy, err := ParsePolicy(tt.policy)
			if err != nil {
				t.Fatalf("policy: %v", err)
			}
			got, err := Plan(tt.src, tt.dst, policy)
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Errorf("Plan = %q, %v; want %q (error %v)", got, err, tt.want, tt.wantErr)
			}
		})
	}
	if _, err := ParsePolicy("RELAY,TELEPORT"); err == nil {
		t.Error("an unknown strategy was accepted")
	}
}

func TestPartSize(t *testing.T) {
	const gib, tib = int64(1) << 30, int64(1) << 40
	limits := storage.PartLimits{MinPartSize: 5 * mib, MaxParts: 10000, MaxObjectSize: 5 * tib, Threshold: 64 * mib}
	for _, size := range []int64{0, limits.Threshold - 1, limits.Threshold + 1, 100 * gib, tib, 5 * tib} {
		part, n, err := PartSize(size, limits)
		if err != nil {
			t.Fatalf("PartSize(%d): %v", size, err)
		}
		if n > limits.MaxParts || n < 1 {
			t.Errorf("PartSize(%d) = %d parts, outside 1..%d", size, n, limits.MaxParts)
		}
		if part < limits.MinPartSize || part%mib != 0 {
			t.Errorf("PartSize(%d) part size %d is below the minimum or not MiB-aligned", size, part)
		}
		if size > 0 && (int64(n-1)*part >= size || int64(n)*part < size) {
			t.Errorf("PartSize(%d): %d parts of %d do not cover the object exactly once", size, n, part)
		}
	}
	if _, _, err := PartSize(5*tib+1, limits); err == nil {
		t.Error("an object above the provider maximum was accepted")
	}
}

func TestCRC32CCombine(t *testing.T) {
	data := randomBytes(1<<20 + 12345)
	tab := crc32.MakeTable(crc32.Castagnoli)
	want := crc32.Checksum(data, tab)
	for _, cut := range []int{0, 1, 4096, len(data) / 2, len(data) - 1, len(data)} {
		got := crc32cCombine(crc32.Checksum(data[:cut], tab), crc32.Checksum(data[cut:], tab), int64(len(data)-cut))
		if got != want {
			t.Errorf("combine at %d = %08x, want %08x", cut, got, want)
		}
	}
}

// noSums hides the checksums a store reports, standing for a store that proves nothing.
type noSums struct{ storage.Store }

func (s noSums) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := s.Store.NewWriter(ctx, p, o)
	return noSumsWriter{w}, err
}

type noSumsWriter struct{ storage.Writer }

func (w noSumsWriter) Commit() (storage.ObjectInfo, error) {
	info, err := w.Writer.Commit()
	info.Checksums = nil
	return info, err
}

// needsSize refuses a write whose size is unknown, as SCP does.
type needsSize struct {
	storage.Store
	writes atomic.Int32
}

func (s *needsSize) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	if o.Size < 0 {
		return nil, storage.Wrap(storage.ErrUnsupported, "write", p, errors.New("size required"))
	}
	s.writes.Add(1)
	return s.Store.NewWriter(ctx, p, o)
}

// refusesMidStream accepts the first chunk of a write, then reports it unsupported, as an
// S3-compatible server answering NotImplemented part-way through an upload does.
type refusesMidStream struct{ storage.Store }

func (s refusesMidStream) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := s.Store.NewWriter(ctx, p, o)
	return &midStreamWriter{Writer: w}, err
}

type midStreamWriter struct {
	storage.Writer
	wrote bool
}

func (w *midStreamWriter) Write(b []byte) (int, error) {
	if w.wrote {
		return 0, storage.Wrap(storage.ErrUnsupported, "write", "", errors.New("not implemented"))
	}
	w.wrote = true
	return w.Writer.Write(b)
}

func TestCopyObjectRecordsWhatWasProven(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("in/data", []byte("payload"))
	src, dst := open(t, d, "src"), open(t, d, "dst")

	res, err := NewEngine(Limits{}).CopyObject(ctx, Relay, src, "in/data", dst, "out/data")
	if err != nil {
		t.Fatalf("copy: %v", err)
	}
	if res.Verification != VerifiedChecksum || res.SHA256 == "" || res.Strategy != Relay || res.Mode != ModeStream {
		t.Errorf("result = %+v, want a streamed relay proven by checksum", res)
	}

	res, err = NewEngine(Limits{}).CopyObject(ctx, Relay, src, "in/data", noSums{dst}, "out/size-only")
	if err != nil || res.Verification != VerifiedSizeOnly {
		t.Errorf("store without checksums: %v, %v; want SIZE_ONLY", res.Verification, err)
	}
	res, err = NewEngine(Limits{Readback: true}).CopyObject(ctx, Relay, src, "in/data", noSums{dst}, "out/readback")
	if err != nil || res.Verification != VerifiedChecksum {
		t.Errorf("readback: %v, %v; want CHECKSUM", res.Verification, err)
	}
	if _, err := NewEngine(Limits{RequireChecksum: true}).CopyObject(ctx, Relay, src, "in/data", noSums{dst}, "out/required"); err == nil {
		t.Error("a size-only transfer succeeded although a checksum is required")
	}
	if _, ok := d.Bucket("dst").Get("out/required"); ok {
		t.Error("an unproven object was left at the destination")
	}

	res, err = NewEngine(Limits{}).CopyObject(ctx, ServerCopy, src, "in/data", dst, "out/server")
	if err != nil || res.Strategy != ServerCopy || res.Verification != VerifiedChecksum {
		t.Errorf("server copy: %+v, %v", res, err)
	}
	if _, err := NewEngine(Limits{MaxBytes: 3}).CopyObject(ctx, Relay, src, "in/data", dst, "out/big"); err == nil {
		t.Error("an object over AIRAVATA_RELAY_MAX_BYTES was relayed")
	}
}

// The checksum to record is the one the destination proved; a size-only transfer has
// none, though the hash of what was read is still known.
func TestOnlyAProvenChecksumIsOneToRecord(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("in", []byte("payload"))
	src, dst := open(t, d, "src"), open(t, d, "dst")
	res, err := NewEngine(Limits{}).CopyObject(ctx, Relay, src, "in", noSums{dst}, "size-only")
	if err != nil {
		t.Fatal(err)
	}
	if res.Verification != VerifiedSizeOnly || res.Checksum() != "" || !strings.HasPrefix(res.Observed(), "sha256:") {
		t.Errorf("size-only copy: %s, checksum %q, observed %q; want no checksum to record", res.Verification, res.Checksum(), res.Observed())
	}
	res, err = NewEngine(Limits{}).CopyObject(ctx, Relay, src, "in", dst, "proven")
	if err != nil {
		t.Fatal(err)
	}
	if res.Verification != VerifiedChecksum || res.Checksum() != res.Observed() || res.Checksum() == "" {
		t.Errorf("proven copy: %s, checksum %q", res.Verification, res.Checksum())
	}
}

// A large object is relayed as parallel parts sized from the object, and the whole-object
// checksum assembled from the parts is what the destination checks.
func TestCopyObjectRelaysLargeObjectsInParts(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	data := randomBytes(5*mib + mib/2)
	d.Bucket("src").Put("big", data)
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}

	res, err := NewEngine(Limits{Parallelism: 3}).CopyObject(ctx, Relay, open(t, d, "src"), "big", open(t, dstDriver, "dst"), "big")
	if err != nil {
		t.Fatalf("copy: %v", err)
	}
	got, _ := dstDriver.Bucket("dst").Get("big")
	if !bytes.Equal(got, data) {
		t.Fatalf("assembled object differs")
	}
	if res.Verification != VerifiedChecksum || res.CRC32C == "" {
		t.Errorf("result = %+v, want CHECKSUM by the combined crc32c", res)
	}
}

// partsOnly hides the whole-object checksums a part writer reports, and says whether the
// provider checked each part.
type partsOnly struct {
	storage.MultipartWriter
	checked *bool
}

func (s partsOnly) NewMultipartWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.PartWriter, error) {
	w, err := s.MultipartWriter.NewMultipartWriter(ctx, p, o)
	if s.checked == nil {
		return partsOnlyWriter{w}, err
	}
	return verifiedParts{partsOnlyWriter{w}, *s.checked}, err
}

type partsOnlyWriter struct{ storage.PartWriter }

func (w partsOnlyWriter) Commit(whole storage.Checksums) (storage.ObjectInfo, error) {
	info, err := w.PartWriter.Commit(whole)
	info.Checksums = nil
	return info, err
}

type verifiedParts struct {
	partsOnlyWriter
	checked bool
}

func (w verifiedParts) PartsVerified() bool { return w.checked }

// A part relay claims PART_CHECKSUMS only when the destination says it checked every
// part, and SIZE_ONLY when it proved neither the parts nor the whole.
func TestCopyPartsClaimsOnlyWhatTheDestinationProved(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("big", randomBytes(3*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	yes, no := true, false
	for _, tc := range []struct {
		name    string
		checked *bool
		want    Verification
	}{
		{"parts checked", &yes, VerifiedPartChecksums},
		{"parts not checked", &no, VerifiedSizeOnly},
		{"cannot tell", nil, VerifiedSizeOnly},
	} {
		dst := open(t, dstDriver, "dst").(storage.MultipartWriter)
		wrapped := struct {
			storage.Store
			partsOnly
		}{dst.(storage.Store), partsOnly{dst, tc.checked}}
		res, err := NewEngine(Limits{}).CopyObject(ctx, Relay, open(t, d, "src"), "big", wrapped, "big-"+tc.name)
		if err != nil || res.Verification != tc.want {
			t.Errorf("%s: %v, %v; want %s", tc.name, res.Verification, err, tc.want)
		}
	}
}

// breaksParts serves every ranged read after the first broken by cut.
type breaksParts struct {
	storage.Store
	cut  func(io.Reader) io.Reader
	once sync.Once
}

func (s *breaksParts) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	r, info, err := s.Store.NewReader(ctx, p, o)
	first := false
	s.once.Do(func() { first = true })
	if err != nil || first {
		return r, info, err
	}
	return io.NopCloser(s.cut(r)), info, nil
}

// A part whose source read fails or ends early is retried, whatever the destination
// makes of the short body.
func TestCopyPartsBlamesABrokenSourceAsTransient(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("big", randomBytes(3*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	for name, cut := range map[string]func(io.Reader) io.Reader{
		"short": func(r io.Reader) io.Reader { return io.LimitReader(r, 10) },
		"reset": func(r io.Reader) io.Reader { return io.MultiReader(io.LimitReader(r, 10), errReader{}) },
	} {
		src := &breaksParts{Store: open(t, d, "src"), cut: cut}
		_, err := NewEngine(Limits{Parallelism: 1}).CopyObject(ctx, Relay, src, "big", open(t, dstDriver, "dst"), "big")
		if !errors.Is(err, storage.ErrTransient) {
			t.Errorf("%s source: %v, want ErrTransient", name, err)
		}
	}
}

// countsOpens counts the readers opened on a store.
type countsOpens struct {
	storage.Store
	opens atomic.Int32
}

func (s *countsOpens) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	s.opens.Add(1)
	return s.Store.NewReader(ctx, p, o)
}

// opensAtWrite records how many source readers were open when each write began, before
// it read a byte: a destination may wait for memory there.
type opensAtWrite struct {
	storage.Store
	mw  storage.MultipartWriter
	src *countsOpens
	mu  sync.Mutex
	got []int32
}

func (s *opensAtWrite) note() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, s.src.opens.Load())
}

func (s *opensAtWrite) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	s.note()
	return s.Store.NewWriter(ctx, p, o)
}

func (s *opensAtWrite) PartLimits() storage.PartLimits { return s.mw.PartLimits() }

func (s *opensAtWrite) NewMultipartWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.PartWriter, error) {
	w, err := s.mw.NewMultipartWriter(ctx, p, o)
	return &opensAtPart{PartWriter: w, s: s}, err
}

type opensAtPart struct {
	storage.PartWriter
	s *opensAtWrite
}

func (w *opensAtPart) WritePart(ctx context.Context, n int, r io.Reader, size int64) error {
	w.s.note()
	return w.PartWriter.WritePart(ctx, n, r, size)
}

// A stream or a part opens its source only once the destination starts reading, so one
// waiting for the destination's memory budget holds no open source.
func TestRelaysOpenTheSourceOnlyWhenTheDestinationReads(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("small", []byte("small object"))
	d.Bucket("src").Put("big", randomBytes(3*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	inner := open(t, dstDriver, "dst")

	src := &countsOpens{Store: open(t, d, "src")}
	dst := &opensAtWrite{Store: inner, mw: inner.(storage.MultipartWriter), src: src}
	if _, err := NewEngine(Limits{}).CopyObject(ctx, Relay, src, "small", dst, "small"); err != nil {
		t.Fatal(err)
	}
	if len(dst.got) != 1 || dst.got[0] != 0 {
		t.Errorf("readers open when the stream's writer opened = %v, want [0]", dst.got)
	}

	src = &countsOpens{Store: open(t, d, "src")}
	dst = &opensAtWrite{Store: inner, mw: inner.(storage.MultipartWriter), src: src}
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObject(ctx, Relay, src, "big", dst, "big"); err != nil {
		t.Fatal(err)
	}
	if want := []int32{0, 1, 2}; !slices.Equal(dst.got, want) {
		t.Errorf("readers open as each part began = %v, want %v", dst.got, want)
	}
}

// rewritesAfterFirstRead replaces the object with same-size content once its first part is read.
type rewritesAfterFirstRead struct {
	storage.Store
	rewrite func()
	once    sync.Once
}

func (s *rewritesAfterFirstRead) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	r, info, err := s.Store.NewReader(ctx, p, o)
	s.once.Do(s.rewrite)
	return r, info, err
}

// A source rewritten while its parts are copied fails the copy rather than assembling a mixed object.
func TestCopyObjectRefusesASourceChangedMidCopy(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("big", randomBytes(5*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 8, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	src := &rewritesAfterFirstRead{Store: open(t, d, "src"), rewrite: func() { d.Bucket("src").Put("big", randomBytes(5*mib)) }}

	_, err := NewEngine(Limits{Parallelism: 1}).CopyObject(ctx, Relay, src, "big", open(t, dstDriver, "dst"), "big")
	if !errors.Is(err, storage.ErrTransient) {
		t.Fatalf("copy of a source changed mid-copy = %v, want ErrTransient", err)
	}
	if _, ok := dstDriver.Bucket("dst").Get("big"); ok {
		t.Error("a mixed object was left at the destination")
	}
}

func spoolFiles(t *testing.T, dir string) int {
	t.Helper()
	entries, _ := os.ReadDir(dir)
	n := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), spoolPattern) {
			n++
		}
	}
	return n
}

// An upload of unknown length streams where the destination accepts that, spools where
// it needs the size first, and never leaves a spool file behind.
func TestUploadChoosesSpoolOnlyWhenStreamingCannotWork(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	dir := t.TempDir()
	e := NewEngine(Limits{SpoolDir: dir, SpoolMemBytes: 16, SpoolMaxBytes: 1024})

	res, err := e.Upload(ctx, strings.NewReader("streamed"), -1, open(t, d, "b"), "a")
	if err != nil || res.Mode != ModeStream {
		t.Errorf("unknown size to a store that accepts it: %+v, %v; want STREAM", res, err)
	}
	strict := &needsSize{Store: open(t, d, "b")}
	res, err = e.Upload(ctx, strings.NewReader("known size"), 10, strict, "b")
	if err != nil || res.Mode != ModeStream {
		t.Errorf("known size: %+v, %v; want STREAM", res, err)
	}
	body := strings.Repeat("x", 100)
	res, err = e.Upload(ctx, strings.NewReader(body), -1, strict, "c")
	if err != nil || res.Mode != ModeSpool || res.Bytes != 100 {
		t.Errorf("unknown size to a store that needs it: %+v, %v; want SPOOL", res, err)
	}
	if got, _ := d.Bucket("b").Get("c"); string(got) != body {
		t.Errorf("spooled upload wrote %d bytes", len(got))
	}
	if _, err := e.Upload(ctx, strings.NewReader(strings.Repeat("y", 2000)), -1, strict, "d"); err == nil {
		t.Error("a spool over AIRAVATA_RELAY_SPOOL_MAX_BYTES succeeded")
	} else if _, ok := IsTooLarge(err); !ok {
		t.Errorf("oversized spool error = %v, want TooLargeError", err)
	}
	if _, ok := d.Bucket("b").Get("d"); ok {
		t.Error("an oversized upload left an object")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	e.Upload(cctx, strings.NewReader(body), -1, strict, "e")
	if n := spoolFiles(t, dir); n != 0 {
		t.Errorf("%d spool files remain", n)
	}
}

// A store that gives up after reading part of the body is an error, not a reason to
// spool what is left: that would store a truncated object.
func TestUploadDoesNotSpoolAPartlyReadBody(t *testing.T) {
	d := memstore.New()
	e := NewEngine(Limits{SpoolDir: t.TempDir(), SpoolMaxBytes: 1 << 20})
	body := io.MultiReader(strings.NewReader("first chunk "), strings.NewReader("second chunk"))
	res, err := e.Upload(context.Background(), body, -1, refusesMidStream{open(t, d, "b")}, "obj")
	if !errors.Is(err, storage.ErrUnsupported) {
		t.Errorf("upload = %+v, %v; want the store's ErrUnsupported", res, err)
	}
	if got, ok := d.Bucket("b").Get("obj"); ok {
		t.Errorf("a truncated object was stored: %q", got)
	}
}

// With one relay slot, a second task waits for the first and both succeed.
func TestRelayLimitsMakeTasksWait(t *testing.T) {
	e := NewEngine(Limits{MaxTransfers: 1})
	release := make(chan struct{})
	started := make(chan struct{})
	var order []int
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Go(func() {
		e.RunTask(context.Background(), func() error {
			close(started)
			<-release
			mu.Lock()
			order = append(order, 1)
			mu.Unlock()
			return nil
		})
	})
	<-started
	wg.Go(func() {
		e.RunTask(context.Background(), func() error {
			mu.Lock()
			order = append(order, 2)
			mu.Unlock()
			return nil
		})
	})
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	early := len(order)
	mu.Unlock()
	if early != 0 {
		t.Fatal("the second task ran while the first held the only slot")
	}
	close(release)
	wg.Wait()
	if len(order) != 2 || order[0] != 1 {
		t.Errorf("order = %v, want [1 2]", order)
	}
}

type memJournal struct {
	mu      sync.Mutex
	entries map[string]Entry
}

func (j *memJournal) Completed(context.Context) (map[string]Entry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make(map[string]Entry, len(j.entries))
	for k, v := range j.entries {
		out[k] = v
	}
	return out, nil
}

func (j *memJournal) Record(_ context.Context, e Entry) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.entries[e.Path] = e
	return nil
}

// A retried tree copy skips verified objects from a listing alone, and recopies one
// whose destination changed.
func TestCopyTreeIsIdempotent(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	for _, name := range []string{"a", "b", "sub/c", "sub/d", "e"} {
		d.Bucket("src").Put("dir/"+name, []byte("content of "+name))
	}
	dst := &needsSize{Store: open(t, d, "dst")}
	journal := &memJournal{entries: map[string]Entry{}}
	e := NewEngine(Limits{Parallelism: 2})

	first, err := e.CopyTree(ctx, Relay, open(t, d, "src"), "dir/", dst, "out/", journal, nil)
	if err != nil {
		t.Fatalf("first copy: %v", err)
	}
	if first.Objects != 5 || first.Skipped != 0 || first.Verification != VerifiedChecksum || first.ManifestDigest == "" {
		t.Errorf("first = %+v", first)
	}
	writes := dst.writes.Load()

	second, err := e.CopyTree(ctx, Relay, open(t, d, "src"), "dir/", dst, "out/", journal, nil)
	if err != nil {
		t.Fatalf("second copy: %v", err)
	}
	if second.Skipped != 5 || dst.writes.Load() != writes || second.ManifestDigest != first.ManifestDigest {
		t.Errorf("second = %+v with %d new writes; want every object skipped", second, dst.writes.Load()-writes)
	}

	d.Bucket("dst").Put("out/sub/c", []byte("tampered"))
	third, err := e.CopyTree(ctx, Relay, open(t, d, "src"), "dir/", dst, "out/", journal, nil)
	if err != nil {
		t.Fatalf("third copy: %v", err)
	}
	if third.Skipped != 4 {
		t.Errorf("third skipped %d, want 4 (the changed object is recopied)", third.Skipped)
	}
	if got, _ := d.Bucket("dst").Get("out/sub/c"); string(got) != "content of sub/c" {
		t.Errorf("changed object = %q, want it recopied", got)
	}
}

// failAfter fails reads of one object part way through.
type failAfter struct {
	storage.Store
	bad string
}

func (f failAfter) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	r, info, err := f.Store.NewReader(ctx, p, o)
	if err != nil || p != f.bad {
		return r, info, err
	}
	return io.NopCloser(io.MultiReader(io.LimitReader(r, 2), errReader{})), info, nil
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

// A tree's verification is the weakest over all its objects, those a retry skipped
// included, as the journal recorded each one.
func TestCopyTreeVerificationCoversSkippedObjects(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	for _, name := range []string{"a", "b", "c"} {
		d.Bucket("src").Put("dir/"+name, []byte("content of "+name))
	}
	src, dst := open(t, d, "src"), open(t, d, "dst")
	journal := &memJournal{entries: map[string]Entry{}}
	e := NewEngine(Limits{})
	copyTree := func() TreeResult {
		t.Helper()
		res, err := e.CopyTree(ctx, Relay, src, "dir/", dst, "out/", journal, nil)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := copyTree(); res.Verification != VerifiedChecksum || journal.entries["a"].Verification != VerifiedChecksum {
		t.Fatalf("first copy = %+v, journal %+v", res, journal.entries)
	}
	if res := copyTree(); res.Skipped != 3 || res.Verification != VerifiedChecksum {
		t.Errorf("retry skipping objects proven by checksum = %+v, want CHECKSUM", res)
	}

	b := journal.entries["b"]
	b.Verification = VerifiedSizeOnly
	journal.entries["b"] = b
	d.Bucket("dst").Put("out/c", []byte("changed"))
	if res := copyTree(); res.Skipped != 2 || res.Verification != VerifiedSizeOnly {
		t.Errorf("retry skipping an object proven by size only = %+v, want SIZE_ONLY", res)
	}

	for p, entry := range journal.entries {
		entry.Verification = ""
		journal.entries[p] = entry
	}
	if res := copyTree(); res.Skipped != 3 || res.Verification != VerifiedSizeOnly {
		t.Errorf("retry over a journal that predates levels = %+v, want SIZE_ONLY", res)
	}
}

func TestCopyTreeFailureLeavesNoTruncatedObject(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("dir/ok", []byte("fine"))
	d.Bucket("src").Put("dir/bad", []byte("will fail"))
	src := failAfter{Store: open(t, d, "src"), bad: "dir/bad"}
	_, err := NewEngine(Limits{}).CopyTree(ctx, Relay, src, "dir/", open(t, d, "dst"), "out/", &memJournal{entries: map[string]Entry{}}, nil)
	if err == nil {
		t.Fatal("tree copy with a failing source succeeded")
	}
	if _, ok := d.Bucket("dst").Get("out/bad"); ok {
		t.Error("a truncated object was committed")
	}
}
